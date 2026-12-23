package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// SourceETagMismatchError reports that a pinned source read returned an ETag
// differing from ExpectedSourceETag before any destination write was attempted.
type SourceETagMismatchError struct {
	Key             string
	ExpectedETag    string
	ObservedETag    string
	ObservedVersion string
}

func (e *SourceETagMismatchError) Error() string {
	return fmt.Sprintf("source object %s ETag mismatch for pinned revision: %s", e.Key, provider.ErrSourceChanged.Error())
}

func (e *SourceETagMismatchError) Unwrap() error { return provider.ErrSourceChanged }

func normalizeReceiptETag(etag string) string {
	trimmed := strings.TrimSpace(etag)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		return trimmed[1 : len(trimmed)-1]
	}
	return trimmed
}

// CopyReceipt describes an acknowledged streamed write, not independent
// destination read-back verification. Unknown provider handles remain empty.
type CopyReceipt struct {
	UploadResult
	SourceLastModified time.Time
	SourceETag         string
	SourceVersion      string
}

// CopyReceiptOptions preserves revision admission, write preconditions and
// phase budgets while requesting the write's payload receipt.
type CopyReceiptOptions struct {
	Upload             UploadOptions
	Revision           *provider.SourceRevision
	ExpectedSourceETag string
	Gate               CopyGate
}

const (
	conditionalConflictMaxAttempts = 3
	conditionalConflictBaseBackoff = 25 * time.Millisecond
)

func retryConditionalConflict(ctx context.Context, enabled bool, fn func() error) error {
	maxAttempts := 1
	if enabled {
		maxAttempts = conditionalConflictMaxAttempts
	}
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			delay := conditionalConflictBaseBackoff * time.Duration(1<<(attempt-1))
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		err = fn()
		if err == nil || !provider.IsConditionalRequestConflict(err) {
			return err
		}
	}
	return err
}

// CopyObjectWithReceipt streams an object using the same bounded upload and
// phase-gate paths as CopyObject. It never issues a HEAD to fill receipt fields.
// On conditional writes encountering HTTP 409 ConditionalRequestConflict, single
// PUTs retry with the same precondition and multipart uploads restart from a
// fresh upload (never retrying CompleteMultipartUpload in place), bounded by
// conditionalConflictMaxAttempts.
func CopyObjectWithReceipt(ctx context.Context, src, dst provider.Provider, srcKey, dstKey string, expectedSize int64, opts CopyReceiptOptions) (CopyReceipt, error) {
	putter, ok := dst.(provider.ObjectPutter)
	if !ok {
		return CopyReceipt{}, errors.New("target provider does not support PutObject")
	}
	condEnabled := hasPrecondition(opts.Upload.Precondition)
	if condEnabled {
		if _, ok := dst.(provider.ConditionalPutter); !ok {
			return CopyReceipt{}, errors.New("target provider does not support conditional PutObject")
		}
	}
	uploadOpts := normalizeUploadOptions(putter, opts.Upload)
	gate := resolveCopyGate(opts.Gate)
	var receipt CopyReceipt
	readSource := func(ctx context.Context) (io.ReadCloser, provider.ObjectMeta, error) {
		body, meta, err := getReceiptSource(ctx, src, srcKey, opts.Revision)
		if err != nil {
			return nil, provider.ObjectMeta{}, err
		}
		if opts.ExpectedSourceETag != "" && normalizeReceiptETag(meta.ETag) != normalizeReceiptETag(opts.ExpectedSourceETag) {
			_ = body.Close()
			return nil, provider.ObjectMeta{}, &SourceETagMismatchError{
				Key:             srcKey,
				ExpectedETag:    normalizeReceiptETag(opts.ExpectedSourceETag),
				ObservedETag:    meta.ETag,
				ObservedVersion: meta.Version,
			}
		}
		if expectedSize > 0 && meta.Size >= 0 && expectedSize != meta.Size {
			_ = body.Close()
			return nil, provider.ObjectMeta{}, &SizeMismatchError{Key: srcKey, Expected: expectedSize, Got: meta.Size}
		}
		receipt.SourceLastModified = meta.LastModified
		receipt.SourceETag = meta.ETag
		receipt.SourceVersion = meta.Version
		return body, meta, nil
	}
	if expectedSize > 0 && shouldUseMultipart(expectedSize, uploadOpts.MultipartThreshold, putter) {
		err := retryConditionalConflict(ctx, condEnabled, func() error {
			return gate.Do(ctx, CopyStageCoupled, func(ctx context.Context) error {
				body, meta, err := readSource(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = body.Close() }()
				receipt.UploadResult, err = UploadReaderWithSize(ctx, putter, dstKey, body, meta.Size, uploadOpts)
				return err
			})
		})
		if err != nil {
			return CopyReceipt{}, err
		}
		return receipt, nil
	}
	var buffered *retryableBody
	err := gate.Do(ctx, CopyStageSourceRead, func(ctx context.Context) error {
		body, meta, err := readSource(ctx)
		if err != nil {
			return err
		}
		buffered, err = newRetryableBodyWithTempDir(ctx, body, meta.Size, uploadOpts.RetryBufferBytes, uploadOpts.TempDir)
		return err
	})
	if err != nil {
		return CopyReceipt{}, err
	}
	defer func() { _ = buffered.Close() }()
	err = retryConditionalConflict(ctx, condEnabled, func() error {
		if _, seekErr := buffered.Reader().Seek(0, io.SeekStart); seekErr != nil {
			return fmt.Errorf("rewind retry buffer: %w", seekErr)
		}
		return gate.Do(ctx, CopyStageDestWrite, func(ctx context.Context) error {
			if shouldUseMultipart(buffered.size, uploadOpts.MultipartThreshold, putter) {
				result, err := uploadMultipartKnownSize(ctx, putter, dstKey, buffered.Reader(), buffered.size, uploadOpts)
				if err != nil {
					return err
				}
				receipt.UploadResult = result
				return nil
			}
			result, err := putSingle(ctx, putter, dstKey, buffered.Reader(), buffered.size, uploadOpts)
			if err != nil {
				return err
			}
			receipt.UploadResult = UploadResult{Bytes: buffered.size, SHA256: buffered.sha256, ETag: result.ETag, Version: result.Version, Mode: "single"}
			return nil
		})
	})
	if err != nil {
		return CopyReceipt{}, err
	}
	return receipt, nil
}

func getReceiptSource(ctx context.Context, src provider.Provider, key string, revision *provider.SourceRevision) (io.ReadCloser, provider.ObjectMeta, error) {
	if revision != nil {
		getter, ok := src.(provider.RevisionGetter)
		if !ok {
			return nil, provider.ObjectMeta{}, provider.ErrReplayUnverifiable
		}
		return getter.GetObjectRevision(ctx, key, *revision)
	}
	// VersionedGetter does not promise metadata from the existing read alone:
	// some adapters issue a preceding metadata request or load a sidecar.
	// Preserve the raw-read contract for unpinned copies.
	getter, ok := src.(provider.ObjectGetter)
	if !ok {
		return nil, provider.ObjectMeta{}, errors.New("source provider does not support GetObject")
	}
	body, size, err := getter.GetObject(ctx, key)
	return body, provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: size}}, err
}
