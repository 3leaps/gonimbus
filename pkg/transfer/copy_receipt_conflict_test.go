package transfer_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/transfer"
)

type conflictTestSrcProvider struct {
	mu      sync.Mutex
	objects map[string][]byte
	gets    int
}

func (p *conflictTestSrcProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *conflictTestSrcProvider) Head(_ context.Context, key string) (*provider.ObjectMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	data, ok := p.objects[key]
	if !ok {
		return nil, provider.ErrNotFound
	}
	return &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: key, Size: int64(len(data)), ETag: "src-etag"}}, nil
}

func (p *conflictTestSrcProvider) Close() error { return nil }

func (p *conflictTestSrcProvider) GetObject(_ context.Context, key string) (io.ReadCloser, int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gets++
	data, ok := p.objects[key]
	if !ok {
		return nil, 0, provider.ErrNotFound
	}
	cp := append([]byte(nil), data...)
	return io.NopCloser(bytes.NewReader(cp)), int64(len(cp)), nil
}

type conflictTestDstProvider struct {
	mu                 sync.Mutex
	objects            map[string][]byte
	singlePutOutcomes  []error
	singlePutCalls     int
	singlePreconds     []provider.PutPrecondition
	mpCompleteOutcomes []error
	mpCreates          int
	mpAborts           int
	mpCompletes        int
	mpPreconds         []provider.PutPrecondition
	mpUploads          map[string][][]byte
	// competingCreateBeforeComplete, when non-nil, writes this payload into the
	// target key immediately before the first CompleteMultipartUploadConditional
	// check, modelling a concurrent writer winning the key mid-upload.
	competingCreateBeforeComplete []byte
}

func newConflictTestDstProvider() *conflictTestDstProvider {
	return &conflictTestDstProvider{
		objects:   map[string][]byte{},
		mpUploads: map[string][][]byte{},
	}
}

func (p *conflictTestDstProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return &provider.ListResult{}, nil
}

func (p *conflictTestDstProvider) Head(_ context.Context, key string) (*provider.ObjectMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	data, ok := p.objects[key]
	if !ok {
		return nil, provider.ErrNotFound
	}
	return &provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Key: key, Size: int64(len(data)), ETag: "dst-etag"}}, nil
}

func (p *conflictTestDstProvider) Close() error { return nil }

func (p *conflictTestDstProvider) PutObject(_ context.Context, key string, body io.Reader, _ int64) error {
	return fmt.Errorf("unexpected unconditional PutObject on %s", key)
}

func (p *conflictTestDstProvider) PutObjectConditional(_ context.Context, key string, body io.Reader, _ int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return provider.PutResult{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	idx := p.singlePutCalls
	p.singlePutCalls++
	p.singlePreconds = append(p.singlePreconds, precond)
	if idx < len(p.singlePutOutcomes) && p.singlePutOutcomes[idx] != nil {
		return provider.PutResult{}, p.singlePutOutcomes[idx]
	}
	if precond.IfAbsent {
		if _, exists := p.objects[key]; exists {
			return provider.PutResult{}, &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: key, Err: provider.ErrAlreadyExists}
		}
	}
	p.objects[key] = data
	return provider.PutResult{ETag: "landed-etag"}, nil
}

func (p *conflictTestDstProvider) CreateMultipartUpload(_ context.Context, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mpCreates++
	id := fmt.Sprintf("upload-%d", p.mpCreates)
	p.mpUploads[id] = nil
	return id, nil
}

func (p *conflictTestDstProvider) UploadPart(_ context.Context, _, uploadID string, partNumber int32, body io.Reader, _ int64) (provider.PartETag, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return provider.PartETag{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mpUploads[uploadID] = append(p.mpUploads[uploadID], data)
	return provider.PartETag{PartNumber: partNumber, ETag: fmt.Sprintf("part-%d", partNumber)}, nil
}

func (p *conflictTestDstProvider) CompleteMultipartUpload(_ context.Context, key, _ string, _ []provider.PartETag) (provider.PutResult, error) {
	return provider.PutResult{}, fmt.Errorf("unexpected unconditional CompleteMultipartUpload on %s", key)
}

func (p *conflictTestDstProvider) AbortMultipartUpload(_ context.Context, _, uploadID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mpAborts++
	delete(p.mpUploads, uploadID)
	return nil
}

func (p *conflictTestDstProvider) CompleteMultipartUploadConditional(_ context.Context, key, uploadID string, _ []provider.PartETag, precond provider.PutPrecondition) (provider.PutResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	idx := p.mpCompletes
	p.mpCompletes++
	p.mpPreconds = append(p.mpPreconds, precond)
	if p.competingCreateBeforeComplete != nil {
		p.objects[key] = append([]byte(nil), p.competingCreateBeforeComplete...)
		p.competingCreateBeforeComplete = nil
	}
	if idx < len(p.mpCompleteOutcomes) && p.mpCompleteOutcomes[idx] != nil {
		return provider.PutResult{}, p.mpCompleteOutcomes[idx]
	}
	if precond.IfAbsent {
		if _, exists := p.objects[key]; exists {
			return provider.PutResult{}, &provider.ProviderError{Op: "CompleteMultipartUpload", Provider: provider.ProviderS3, Key: key, Err: provider.ErrAlreadyExists}
		}
	}
	var assembled []byte
	for _, part := range p.mpUploads[uploadID] {
		assembled = append(assembled, part...)
	}
	p.objects[key] = assembled
	delete(p.mpUploads, uploadID)
	return provider.PutResult{ETag: "mp-etag"}, nil
}

func TestCopyObjectWithReceipt_SinglePut409RetryMatrix(t *testing.T) {
	conflict409 := &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: "dst/obj", Err: provider.ErrConditionalRequestConflict}
	exists412 := &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderS3, Key: "dst/obj", Err: provider.ErrAlreadyExists}

	t.Run("409 then success preserves precondition and lands exact bytes", func(t *testing.T) {
		src := &conflictTestSrcProvider{objects: map[string][]byte{"src/obj": []byte("payload-abc")}}
		dst := newConflictTestDstProvider()
		dst.singlePutOutcomes = []error{conflict409, nil}

		receipt, err := transfer.CopyObjectWithReceipt(context.Background(), src, dst, "src/obj", "dst/obj", 11, transfer.CopyReceiptOptions{
			Upload: transfer.UploadOptions{Precondition: provider.PutPrecondition{IfAbsent: true}},
		})
		require.NoError(t, err)
		require.Equal(t, int64(11), receipt.Bytes)
		require.Equal(t, []byte("payload-abc"), dst.objects["dst/obj"])
		require.Equal(t, 2, dst.singlePutCalls)
		require.Len(t, dst.singlePreconds, 2)
		require.True(t, dst.singlePreconds[0].IfAbsent)
		require.True(t, dst.singlePreconds[1].IfAbsent)
	})

	t.Run("409 then 412 surfaces AlreadyExists without replacing", func(t *testing.T) {
		src := &conflictTestSrcProvider{objects: map[string][]byte{"src/obj": []byte("payload-new")}}
		dst := newConflictTestDstProvider()
		dst.singlePutOutcomes = []error{conflict409, exists412}

		_, err := transfer.CopyObjectWithReceipt(context.Background(), src, dst, "src/obj", "dst/obj", 11, transfer.CopyReceiptOptions{
			Upload: transfer.UploadOptions{Precondition: provider.PutPrecondition{IfAbsent: true}},
		})
		require.Error(t, err)
		require.True(t, provider.IsAlreadyExists(err))
		require.False(t, provider.IsConditionalRequestConflict(err))
		require.Equal(t, 2, dst.singlePutCalls)
	})

	t.Run("409 until retries exhausted returns ConditionalRequestConflict never AlreadyExists", func(t *testing.T) {
		src := &conflictTestSrcProvider{objects: map[string][]byte{"src/obj": []byte("payload-abc")}}
		dst := newConflictTestDstProvider()
		dst.singlePutOutcomes = []error{conflict409, conflict409, conflict409}

		_, err := transfer.CopyObjectWithReceipt(context.Background(), src, dst, "src/obj", "dst/obj", 11, transfer.CopyReceiptOptions{
			Upload: transfer.UploadOptions{Precondition: provider.PutPrecondition{IfAbsent: true}},
		})
		require.Error(t, err)
		require.True(t, provider.IsConditionalRequestConflict(err))
		require.False(t, provider.IsAlreadyExists(err))
		require.False(t, provider.IsPreconditionFailed(err))
		require.Equal(t, 3, dst.singlePutCalls)
	})
}

func TestCopyObjectWithReceipt_Multipart409RestartAndCompetingCreate(t *testing.T) {
	conflict409 := &provider.ProviderError{Op: "CompleteMultipartUpload", Provider: provider.ProviderS3, Key: "dst/big", Err: provider.ErrConditionalRequestConflict}
	payload := bytes.Repeat([]byte("M"), 2048)

	t.Run("409 on multipart completion aborts and restarts full multipart upload", func(t *testing.T) {
		src := &conflictTestSrcProvider{objects: map[string][]byte{"src/big": payload}}
		dst := newConflictTestDstProvider()
		dst.mpCompleteOutcomes = []error{conflict409, nil}

		receipt, err := transfer.CopyObjectWithReceipt(context.Background(), src, dst, "src/big", "dst/big", int64(len(payload)), transfer.CopyReceiptOptions{
			Upload: transfer.UploadOptions{
				MultipartThreshold:    1024,
				MultipartThresholdSet: true,
				PartSizeBytes:         1024,
				Precondition:          provider.PutPrecondition{IfAbsent: true},
			},
		})
		require.NoError(t, err)
		require.Equal(t, "multipart", receipt.Mode)
		require.Equal(t, payload, dst.objects["dst/big"])
		require.Equal(t, 2, dst.mpCreates, "409 must restart a fresh multipart upload")
		require.Equal(t, 1, dst.mpAborts, "conflicted multipart upload must be aborted")
		require.Equal(t, 2, dst.mpCompletes)
		require.True(t, dst.mpPreconds[0].IfAbsent)
		require.True(t, dst.mpPreconds[1].IfAbsent)
	})

	t.Run("competing create before multipart completion fails with AlreadyExists and leaves winner untouched", func(t *testing.T) {
		winner := []byte("competing-winner-bytes")
		src := &conflictTestSrcProvider{objects: map[string][]byte{"src/big": payload}}
		dst := newConflictTestDstProvider()
		dst.competingCreateBeforeComplete = winner

		_, err := transfer.CopyObjectWithReceipt(context.Background(), src, dst, "src/big", "dst/big", int64(len(payload)), transfer.CopyReceiptOptions{
			Upload: transfer.UploadOptions{
				MultipartThreshold:    1024,
				MultipartThresholdSet: true,
				PartSizeBytes:         1024,
				Precondition:          provider.PutPrecondition{IfAbsent: true},
			},
		})
		require.Error(t, err)
		require.True(t, provider.IsAlreadyExists(err))
		require.Equal(t, winner, dst.objects["dst/big"], "winner bytes must remain intact")
		require.Equal(t, 1, dst.mpAborts, "losing multipart upload must be aborted")
	})
}
