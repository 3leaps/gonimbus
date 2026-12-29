package gcs

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"strconv"
	"strings"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/storage"
	"golang.org/x/oauth2"
	googleoauth "golang.org/x/oauth2/google"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/3leaps/gonimbus/pkg/provider"
	"github.com/3leaps/gonimbus/pkg/transfer"
)

// Provider implements read operations for Google Cloud Storage.
type Provider struct {
	client               *storage.Client
	bucket               string
	maxKeys              int
	anonymous            bool
	writerChunkSizeBytes int
}

var (
	_ provider.Provider            = (*Provider)(nil)
	_ provider.PrefixLister        = (*Provider)(nil)
	_ provider.DelimiterLister     = (*Provider)(nil)
	_ provider.ObjectGetter        = (*Provider)(nil)
	_ provider.VersionedGetter     = (*Provider)(nil)
	_ provider.ObjectRanger        = (*Provider)(nil)
	_ provider.ObjectPutter        = (*Provider)(nil)
	_ provider.ConditionalPutter   = (*Provider)(nil)
	_ provider.MetadataAwarePutter = (*Provider)(nil)
	_ provider.ObjectDeleter       = (*Provider)(nil)
)

var adcTokenSource = googleoauth.DefaultTokenSource

// New creates a new GCS provider with the given configuration.
func New(ctx context.Context, cfg Config) (*Provider, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	clientOpts, err := clientOptionsForConfig(ctx, cfg)
	if err != nil {
		return nil, wrapGCSError("New", cfg.Bucket, "", err)
	}
	clientOpts = append(clientOpts, storage.WithJSONReads())

	client, err := storage.NewClient(ctx, clientOpts...)
	if err != nil {
		return nil, wrapGCSError("New", cfg.Bucket, "", err)
	}

	maxKeys := cfg.MaxKeys
	if maxKeys <= 0 {
		maxKeys = DefaultMaxKeys
	}
	if maxKeys > MaxAllowedKeys {
		maxKeys = MaxAllowedKeys
	}

	return &Provider{
		client:               client,
		bucket:               cfg.Bucket,
		maxKeys:              maxKeys,
		anonymous:            cfg.Anonymous,
		writerChunkSizeBytes: cfg.WriterChunkSizeBytes,
	}, nil
}

func clientOptionsForConfig(ctx context.Context, cfg Config) ([]option.ClientOption, error) {
	httpClient := transportTunedHTTPClient(cfg)
	if httpClient == nil {
		return cfg.AuthClientOptions(), nil
	}

	switch {
	case cfg.Anonymous:
		return []option.ClientOption{option.WithHTTPClient(httpClient)}, nil
	case cfg.TokenSource != nil:
		ctx = context.WithValue(ctx, oauth2.HTTPClient, httpClient)
		return []option.ClientOption{option.WithHTTPClient(oauth2.NewClient(ctx, cfg.TokenSource))}, nil
	default:
		// Keep ADC ambient: callers can request transport sizing, but cannot
		// provide credential file paths or endpoint overrides through Config.
		ctx = context.WithValue(ctx, oauth2.HTTPClient, httpClient)
		tokenSource, err := adcTokenSource(ctx, DefaultScopes()...)
		if err != nil {
			return nil, err
		}
		return []option.ClientOption{option.WithHTTPClient(oauth2.NewClient(ctx, tokenSource))}, nil
	}
}

func transportTunedHTTPClient(cfg Config) *http.Client {
	if cfg.MaxIdleConnsPerHost <= 0 && cfg.MaxConnsPerHost <= 0 {
		return nil
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.MaxIdleConnsPerHost > 0 {
		tr.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost
		if tr.MaxIdleConns < cfg.MaxIdleConnsPerHost {
			tr.MaxIdleConns = cfg.MaxIdleConnsPerHost
		}
	}
	if cfg.MaxConnsPerHost > 0 {
		tr.MaxConnsPerHost = cfg.MaxConnsPerHost
	}
	return &http.Client{Transport: tr}
}

// List returns a page of objects with the given prefix.
func (p *Provider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	iter := p.client.Bucket(p.bucket).Objects(ctx, &storage.Query{Prefix: opts.Prefix})
	pager := iterator.NewPager(iter, clampMaxKeys(opts.MaxKeys, p.maxKeys), opts.ContinuationToken)

	var attrs []*storage.ObjectAttrs
	nextToken, err := pager.NextPage(&attrs)
	if err != nil {
		return nil, p.wrapError("List", "", err)
	}

	objects := make([]provider.ObjectSummary, 0, len(attrs))
	for _, attr := range attrs {
		objects = append(objects, objectSummaryFromAttrs(attr))
	}

	return &provider.ListResult{
		Objects:           objects,
		ContinuationToken: nextToken,
		IsTruncated:       nextToken != "",
	}, nil
}

// Head returns metadata for a single object.
func (p *Provider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	attrs, err := p.client.Bucket(p.bucket).Object(key).Attrs(ctx)
	if err != nil {
		return nil, p.wrapError("Head", key, err)
	}
	return objectMetaFromAttrs(attrs), nil
}

// ListCommonPrefixes returns immediate child prefixes for prefix discovery.
func (p *Provider) ListCommonPrefixes(ctx context.Context, opts provider.ListCommonPrefixesOptions) (*provider.ListCommonPrefixesResult, error) {
	delimiter := opts.Delimiter
	if delimiter == "" {
		delimiter = "/"
	}
	iter := p.client.Bucket(p.bucket).Objects(ctx, &storage.Query{Prefix: opts.Prefix, Delimiter: delimiter})
	pager := iterator.NewPager(iter, clampMaxKeys(opts.MaxKeys, p.maxKeys), opts.ContinuationToken)

	var attrs []*storage.ObjectAttrs
	nextToken, err := pager.NextPage(&attrs)
	if err != nil {
		return nil, p.wrapError("ListCommonPrefixes", "", err)
	}

	prefixes := make([]string, 0, len(attrs))
	for _, attr := range attrs {
		if attr != nil && attr.Prefix != "" {
			prefixes = append(prefixes, attr.Prefix)
		}
	}
	return &provider.ListCommonPrefixesResult{
		Prefixes:          prefixes,
		ContinuationToken: nextToken,
		IsTruncated:       nextToken != "",
	}, nil
}

// ListWithDelimiter returns direct objects and immediate child prefixes.
func (p *Provider) ListWithDelimiter(ctx context.Context, opts provider.ListWithDelimiterOptions) (*provider.ListWithDelimiterResult, error) {
	delimiter := opts.Delimiter
	if delimiter == "" {
		delimiter = "/"
	}
	iter := p.client.Bucket(p.bucket).Objects(ctx, &storage.Query{Prefix: opts.Prefix, Delimiter: delimiter})
	pager := iterator.NewPager(iter, clampMaxKeys(opts.MaxKeys, p.maxKeys), opts.ContinuationToken)

	var attrs []*storage.ObjectAttrs
	nextToken, err := pager.NextPage(&attrs)
	if err != nil {
		return nil, p.wrapError("ListWithDelimiter", "", err)
	}

	objects := make([]provider.ObjectSummary, 0, len(attrs))
	prefixes := make([]string, 0, len(attrs))
	for _, attr := range attrs {
		if attr == nil {
			continue
		}
		if attr.Prefix != "" {
			prefixes = append(prefixes, attr.Prefix)
			continue
		}
		objects = append(objects, objectSummaryFromAttrs(attr))
	}
	return &provider.ListWithDelimiterResult{
		Objects:           objects,
		CommonPrefixes:    prefixes,
		ContinuationToken: nextToken,
		IsTruncated:       nextToken != "",
	}, nil
}

// GetObject downloads an object as a stream.
func (p *Provider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	reader, err := p.client.Bucket(p.bucket).Object(key).NewReader(ctx)
	if err != nil {
		return nil, 0, p.wrapError("GetObject", key, err)
	}
	return reader, reader.Attrs.Size, nil
}

// GetObjectVersioned downloads an object and returns the generation observed
// from the same read handle.
func (p *Provider) GetObjectVersioned(ctx context.Context, key string) (io.ReadCloser, provider.ObjectMeta, error) {
	obj := p.client.Bucket(p.bucket).Object(key)
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		return nil, provider.ObjectMeta{}, p.wrapError("GetObjectVersioned", key, err)
	}

	reader, err := obj.Generation(attrs.Generation).NewReader(ctx)
	if err != nil {
		return nil, provider.ObjectMeta{}, p.wrapError("GetObjectVersioned", key, err)
	}
	return reader, *objectMetaFromAttrs(attrs), nil
}

// HeadRevision returns metadata for exactly the admitted generation or ETag
// without falling back to an unversioned HEAD of the current object.
func (p *Provider) HeadRevision(ctx context.Context, key string, revision provider.SourceRevision) (*provider.ObjectMeta, error) {
	if err := revision.Validate(); err != nil {
		return nil, err
	}
	obj := p.client.Bucket(p.bucket).Object(key)
	switch revision.Kind {
	case provider.RevisionNative:
		parsed, err := strconv.ParseInt(revision.Value, 10, 64)
		if err != nil || parsed <= 0 {
			return nil, fmt.Errorf("%w: invalid GCS generation", provider.ErrReplayUnverifiable)
		}
		attrs, err := obj.Generation(parsed).Attrs(ctx)
		if err != nil {
			wrapped := p.wrapError("HeadRevision", key, err)
			if provider.IsNotFound(wrapped) {
				if _, liveErr := obj.Attrs(ctx); liveErr != nil {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					if provider.IsNotFound(p.wrapError("HeadRevision", key, liveErr)) {
						return nil, wrapped
					}
				}
				return nil, &provider.ProviderError{
					Op:       "HeadRevision",
					Provider: provider.ProviderGCS,
					Bucket:   p.bucket,
					Key:      key,
					Err:      provider.ErrSourceChanged,
				}
			}
			return nil, wrapped
		}
		meta := objectMetaFromAttrs(attrs)
		if meta.Version != revision.Value {
			return nil, &provider.ProviderError{
				Op:       "HeadRevision",
				Provider: provider.ProviderGCS,
				Bucket:   p.bucket,
				Key:      key,
				Err:      observedSourceRevisionError{etag: meta.ETag, version: meta.Version},
			}
		}
		return meta, nil
	case provider.RevisionETag:
		attrs, err := obj.Attrs(ctx)
		if err != nil {
			return nil, p.wrapError("HeadRevision", key, err)
		}
		if strings.Trim(strings.TrimSpace(attrs.Etag), "\"") != strings.Trim(strings.TrimSpace(revision.Value), "\"") {
			return nil, &provider.ProviderError{
				Op:       "HeadRevision",
				Provider: provider.ProviderGCS,
				Bucket:   p.bucket,
				Key:      key,
				Err:      provider.ErrSourceChanged,
			}
		}
		return objectMetaFromAttrs(attrs), nil
	default:
		return nil, provider.ErrReplayUnverifiable
	}
}

var gcsCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

type observedSourceRevisionError struct {
	etag    string
	version string
}

func (e observedSourceRevisionError) Error() string { return provider.ErrSourceChanged.Error() }
func (e observedSourceRevisionError) Unwrap() error { return provider.ErrSourceChanged }
func (e observedSourceRevisionError) ObservedSourceRevision() (string, string) {
	return e.etag, e.version
}

// verifyingGCSReader verifies the downloaded media stream against the pinned
// object's expected size and Castagnoli CRC32C so a media endpoint that ignores
// the generation query parameter and serves different bytes fails closed with
// provider.ErrSourceChanged before the caller commits a destination write.
type verifyingGCSReader struct {
	inner        io.ReadCloser
	bucket       string
	key          string
	expectedSize int64
	checkSize    bool
	expectedCRC  uint32
	checkCRC     bool
	hasher       hash.Hash32
	readBytes    int64
}

func (r *verifyingGCSReader) Read(p []byte) (int, error) {
	n, err := r.inner.Read(p)
	if n > 0 {
		r.readBytes += int64(n)
		if r.checkCRC {
			_, _ = r.hasher.Write(p[:n])
		}
		if r.checkSize && r.readBytes > r.expectedSize {
			return n, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderGCS,
				Bucket:   r.bucket,
				Key:      r.key,
				Err:      provider.ErrSourceChanged,
			}
		}
	}
	if err != nil && !errors.Is(err, io.EOF) && strings.Contains(err.Error(), "bad CRC on read") {
		return n, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderGCS,
			Bucket:   r.bucket,
			Key:      r.key,
			Err:      errors.Join(provider.ErrSourceChanged, err),
		}
	}
	if errors.Is(err, io.EOF) {
		if r.checkSize && r.readBytes != r.expectedSize {
			return n, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderGCS,
				Bucket:   r.bucket,
				Key:      r.key,
				Err:      provider.ErrSourceChanged,
			}
		}
		if r.checkCRC && r.hasher.Sum32() != r.expectedCRC {
			return n, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderGCS,
				Bucket:   r.bucket,
				Key:      r.key,
				Err:      provider.ErrSourceChanged,
			}
		}
	}
	return n, err
}

func (r *verifyingGCSReader) Close() error { return r.inner.Close() }

// GetObjectRevision downloads exactly the admitted generation or ETag.
func (p *Provider) GetObjectRevision(ctx context.Context, key string, revision provider.SourceRevision) (io.ReadCloser, provider.ObjectMeta, error) {
	if err := revision.Validate(); err != nil {
		return nil, provider.ObjectMeta{}, err
	}
	obj := p.client.Bucket(p.bucket).Object(key)
	var generation int64
	switch revision.Kind {
	case provider.RevisionNative:
		parsed, err := strconv.ParseInt(revision.Value, 10, 64)
		if err != nil || parsed <= 0 {
			return nil, provider.ObjectMeta{}, fmt.Errorf("%w: invalid GCS generation", provider.ErrReplayUnverifiable)
		}
		generation = parsed
	case provider.RevisionETag:
		attrs, err := obj.Attrs(ctx)
		if err != nil {
			return nil, provider.ObjectMeta{}, p.wrapError("GetObjectRevision", key, err)
		}
		if strings.Trim(strings.TrimSpace(attrs.Etag), "\"") != strings.Trim(strings.TrimSpace(revision.Value), "\"") {
			return nil, provider.ObjectMeta{}, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderGCS,
				Bucket:   p.bucket,
				Key:      key,
				Err:      provider.ErrSourceChanged,
			}
		}
		generation = attrs.Generation
	default:
		return nil, provider.ObjectMeta{}, provider.ErrReplayUnverifiable
	}
	versioned := obj.Generation(generation)
	attrs, err := versioned.Attrs(ctx)
	if err != nil {
		wrapped := p.wrapError("GetObjectRevision", key, err)
		if provider.IsNotFound(wrapped) {
			if revision.Kind == provider.RevisionNative {
				if _, liveErr := obj.Attrs(ctx); liveErr != nil {
					if ctx.Err() != nil {
						return nil, provider.ObjectMeta{}, ctx.Err()
					}
					if provider.IsNotFound(p.wrapError("GetObjectRevision", key, liveErr)) {
						return nil, provider.ObjectMeta{}, wrapped
					}
				}
			}
			return nil, provider.ObjectMeta{}, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderGCS,
				Bucket:   p.bucket,
				Key:      key,
				Err:      provider.ErrSourceChanged,
			}
		}
		return nil, provider.ObjectMeta{}, wrapped
	}
	meta := *objectMetaFromAttrs(attrs)
	if revision.Kind == provider.RevisionNative && meta.Version != revision.Value {
		return nil, provider.ObjectMeta{}, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderGCS,
			Bucket:   p.bucket,
			Key:      key,
			Err:      observedSourceRevisionError{etag: meta.ETag, version: meta.Version},
		}
	}
	reader, err := versioned.NewReader(ctx)
	if err != nil {
		wrapped := p.wrapError("GetObjectRevision", key, err)
		if provider.IsNotFound(wrapped) {
			if revision.Kind == provider.RevisionNative {
				if _, liveErr := obj.Attrs(ctx); liveErr != nil {
					if ctx.Err() != nil {
						return nil, provider.ObjectMeta{}, ctx.Err()
					}
					if provider.IsNotFound(p.wrapError("GetObjectRevision", key, liveErr)) {
						return nil, provider.ObjectMeta{}, wrapped
					}
				}
			}
			return nil, provider.ObjectMeta{}, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderGCS,
				Bucket:   p.bucket,
				Key:      key,
				Err:      provider.ErrSourceChanged,
			}
		}
		return nil, provider.ObjectMeta{}, wrapped
	}
	// Refuse transparently decompressed responses on pinned revision reads:
	// GCS does not supply a verifiable stored-object checksum or byte length
	// for transcoded media streams, so accepting them would bypass pinning.
	if reader.Attrs.Decompressed {
		_ = reader.Close()
		return nil, provider.ObjectMeta{}, fmt.Errorf("%w: transparently decompressed GCS response cannot be verified against stored revision checksum", provider.ErrReplayUnverifiable)
	}
	// Validate authoritative media-response attributes against the pinned
	// generation's metadata before exposing the body stream.
	if reader.Attrs.Size >= 0 && attrs.Size >= 0 && reader.Attrs.Size != attrs.Size {
		_ = reader.Close()
		return nil, provider.ObjectMeta{}, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderGCS,
			Bucket:   p.bucket,
			Key:      key,
			Err:      provider.ErrSourceChanged,
		}
	}
	if reader.Attrs.CRC32C != 0 && reader.Attrs.CRC32C != attrs.CRC32C {
		_ = reader.Close()
		return nil, provider.ObjectMeta{}, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderGCS,
			Bucket:   p.bucket,
			Key:      key,
			Err:      provider.ErrSourceChanged,
		}
	}
	if reader.Attrs.Metageneration > 0 && attrs.Metageneration > 0 && reader.Attrs.Metageneration != attrs.Metageneration {
		_ = reader.Close()
		return nil, provider.ObjectMeta{}, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderGCS,
			Bucket:   p.bucket,
			Key:      key,
			Err:      provider.ErrSourceChanged,
		}
	}
	// Always verify streamed byte count and Castagnoli CRC32C against the pinned
	// generation's authoritative metadata — including valid zero CRC32C values
	// (such as empty objects or payloads like 0xab9be09b whose CRC32C is 0).
	vr := &verifyingGCSReader{
		inner:        reader,
		bucket:       p.bucket,
		key:          key,
		expectedSize: attrs.Size,
		checkSize:    attrs.Size >= 0,
		expectedCRC:  attrs.CRC32C,
		checkCRC:     true,
		hasher:       crc32.New(gcsCRC32CTable),
	}
	return vr, meta, nil
}

// GetRange downloads a byte range as a stream.
func (p *Provider) GetRange(ctx context.Context, key string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	if start < 0 {
		return nil, 0, p.wrapError("GetRange", key, errors.New("start must be >= 0"))
	}
	if endInclusive < start {
		return nil, 0, p.wrapError("GetRange", key, errors.New("end must be >= start"))
	}
	length := endInclusive - start + 1
	reader, err := p.client.Bucket(p.bucket).Object(key).NewRangeReader(ctx, start, length)
	if err != nil {
		return nil, 0, p.wrapError("GetRange", key, err)
	}
	return reader, length, nil
}

// PutObject uploads an object.
func (p *Provider) PutObject(ctx context.Context, key string, body io.Reader, contentLength int64) error {
	return p.PutObjectWithOptions(ctx, key, body, contentLength, provider.PutOptions{})
}

func (p *Provider) PutObjectWithOptions(ctx context.Context, key string, body io.Reader, contentLength int64, opts provider.PutOptions) error {
	_, err := p.PutObjectResultWithOptions(ctx, key, body, contentLength, opts)
	return err
}

func (p *Provider) PutObjectResult(ctx context.Context, key string, body io.Reader, contentLength int64) (provider.PutResult, error) {
	return p.PutObjectResultWithOptions(ctx, key, body, contentLength, provider.PutOptions{})
}

func (p *Provider) PutObjectResultWithOptions(ctx context.Context, key string, body io.Reader, _ int64, opts provider.PutOptions) (provider.PutResult, error) {
	if err := p.guardWrite("PutObject", key); err != nil {
		return provider.PutResult{}, err
	}
	writer := p.newWriter(ctx, p.client.Bucket(p.bucket).Object(key), opts)
	if _, err := io.Copy(writer, body); err != nil {
		_ = writer.Close()
		return provider.PutResult{}, p.wrapError("PutObject", key, err)
	}
	if err := writer.Close(); err != nil {
		return provider.PutResult{}, p.wrapError("PutObject", key, err)
	}
	return putResultFromAttrs(writer.Attrs()), nil
}

func (p *Provider) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	return p.PutObjectConditionalWithOptions(ctx, key, body, contentLength, precond, provider.PutOptions{})
}

func (p *Provider) PutObjectConditionalWithOptions(ctx context.Context, key string, body io.Reader, _ int64, precond provider.PutPrecondition, opts provider.PutOptions) (provider.PutResult, error) {
	if err := p.guardWrite("PutObjectConditional", key); err != nil {
		return provider.PutResult{}, err
	}
	if err := precond.Validate(); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if precond.IfMatchETag != nil {
		return provider.PutResult{}, &provider.ProviderError{
			Op:       "PutObjectConditional",
			Provider: provider.ProviderGCS,
			Bucket:   p.bucket,
			Key:      key,
			Err:      provider.ErrUnsupportedPrecondition,
		}
	}

	obj := p.client.Bucket(p.bucket).Object(key)
	if precond.IfAbsent {
		obj = obj.If(storage.Conditions{DoesNotExist: true})
	}
	writer := p.newWriter(ctx, obj, opts)
	if _, err := io.Copy(writer, body); err != nil {
		_ = writer.Close()
		return provider.PutResult{}, p.wrapConditionalPutError(key, precond, err)
	}
	if err := writer.Close(); err != nil {
		return provider.PutResult{}, p.wrapConditionalPutError(key, precond, err)
	}
	return putResultFromAttrs(writer.Attrs()), nil
}

// Compile-time assertions: GCS is a ConditionalCapabilityReporter and a
// ConditionalPutter (for its IfAbsent generation precondition); it declares no
// If-Match, so it is not required to be a ConditionalMultipartCompleter.
var (
	_ provider.ConditionalCapabilityReporter = (*Provider)(nil)
	_ provider.ConditionalPutter             = (*Provider)(nil)
)

// ConditionalWriteCapabilities declares the conditional-write predicates this
// GCS adapter honors: IfAbsent only, mapped to a DoesNotExist generation
// precondition. GCS has no ETag If-Match compare-and-swap here, so IfMatchETag
// is not offered and PutObjectConditional returns ErrUnsupportedPrecondition for
// it; conditional multipart completion is likewise unsupported.
func (p *Provider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return provider.ConditionalWriteCapabilities{
		IfAbsent:                       true,
		IfMatchETag:                    false,
		ConditionalMultipartCompletion: false,
	}
}

// DeleteObject deletes an object.
func (p *Provider) DeleteObject(ctx context.Context, key string) error {
	if err := p.guardWrite("DeleteObject", key); err != nil {
		return err
	}
	if err := p.client.Bucket(p.bucket).Object(key).Delete(ctx); err != nil {
		return p.wrapError("DeleteObject", key, err)
	}
	return nil
}

// Close releases resources held by the SDK client.
func (p *Provider) Close() error {
	if p == nil || p.client == nil {
		return nil
	}
	return p.client.Close()
}

func (p *Provider) newWriter(ctx context.Context, obj *storage.ObjectHandle, opts provider.PutOptions) *storage.Writer {
	writer := obj.NewWriter(ctx)
	if p.writerChunkSizeBytes > 0 {
		writer.ChunkSize = p.writerChunkSizeBytes
	}
	if opts.ContentType != "" {
		writer.ContentType = opts.ContentType
	}
	if len(opts.UserMetadata) > 0 {
		writer.Metadata = opts.UserMetadata
	}
	if opts.StorageClass != "" {
		writer.StorageClass = opts.StorageClass
	}
	return writer
}

// guardWrite is the fail-closed chokepoint for anonymous providers. Every GCS
// mutating method must call it before constructing or issuing a request.
func (p *Provider) guardWrite(op, key string) error {
	if !p.anonymous {
		return nil
	}
	return &provider.ProviderError{
		Op:       op,
		Provider: provider.ProviderGCS,
		Bucket:   p.bucket,
		Key:      key,
		Err:      errors.Join(provider.ErrAccessDenied, provider.ErrAnonymousReadOnly),
	}
}

func (p *Provider) wrapError(op, key string, err error) error {
	return wrapGCSError(op, p.bucket, key, err)
}

func (p *Provider) wrapConditionalPutError(key string, precond provider.PutPrecondition, err error) error {
	wrapped := p.wrapError("PutObjectConditional", key, err)
	if !isGCSPreconditionFailure(err) {
		return wrapped
	}
	if providerErr, ok := wrapped.(*provider.ProviderError); ok {
		if precond.IfAbsent {
			providerErr.Err = provider.ErrAlreadyExists
			return providerErr
		}
		if precond.IfMatchETag != nil {
			providerErr.Err = provider.ErrPreconditionFailed
			return providerErr
		}
	}
	return wrapped
}

func wrapGCSError(op, bucket, key string, err error) error {
	wrapped := &provider.ProviderError{
		Op:       op,
		Provider: provider.ProviderGCS,
		Bucket:   bucket,
		Key:      key,
		Err:      err,
	}

	switch {
	case errors.Is(err, storage.ErrObjectNotExist):
		wrapped.Err = provider.ErrNotFound
		return wrapped
	case errors.Is(err, storage.ErrBucketNotExist):
		wrapped.Err = provider.ErrBucketNotFound
		return wrapped
	case isGCSCredentialRefreshFailure(err):
		wrapped.Err = errors.Join(gcsCredentialFailureSentinel(err), err)
		return wrapped
	}
	// A token endpoint answer keeps its HTTP status even when the error text
	// carries only a structured OAuth error code.
	switch status := gcsTokenEndpointStatus(err); {
	case status == http.StatusTooManyRequests:
		wrapped.Err = provider.ErrThrottled
		return wrapped
	case status == http.StatusRequestTimeout || status >= http.StatusInternalServerError:
		wrapped.Err = provider.ErrProviderUnavailable
		return wrapped
	}

	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		if isGCSThrottleError(apiErr) {
			wrapped.Err = provider.ErrThrottled
			return wrapped
		}
		switch apiErr.Code {
		case http.StatusUnauthorized:
			wrapped.Err = provider.ErrInvalidCredentials
		case http.StatusForbidden:
			wrapped.Err = provider.ErrAccessDenied
		case http.StatusNotFound:
			if key == "" {
				wrapped.Err = provider.ErrBucketNotFound
			} else {
				wrapped.Err = provider.ErrNotFound
			}
		case http.StatusPreconditionFailed:
			wrapped.Err = provider.ErrPreconditionFailed
		case http.StatusTooManyRequests:
			wrapped.Err = provider.ErrThrottled
		case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			wrapped.Err = provider.ErrProviderUnavailable
		}
		return wrapped
	}

	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "credential") && (strings.Contains(msg, "refresh") || strings.Contains(msg, "token")) && !gcsTokenFetchNotRejected(err):
		wrapped.Err = errors.Join(gcsCredentialFailureSentinel(err), err)
	case strings.Contains(msg, "access denied") || strings.Contains(msg, "forbidden") || strings.Contains(msg, "permission") || strings.Contains(msg, " 403"):
		wrapped.Err = provider.ErrAccessDenied
	case strings.Contains(msg, "unauthorized") || strings.Contains(msg, " 401"):
		wrapped.Err = provider.ErrInvalidCredentials
	case strings.Contains(msg, "not found") || strings.Contains(msg, " 404"):
		if key == "" {
			wrapped.Err = provider.ErrBucketNotFound
		} else {
			wrapped.Err = provider.ErrNotFound
		}
	case strings.Contains(msg, "rate") || strings.Contains(msg, "quota") || strings.Contains(msg, " 429"):
		wrapped.Err = provider.ErrThrottled
	case strings.Contains(msg, "unavailable") || strings.Contains(msg, " 503"):
		wrapped.Err = provider.ErrProviderUnavailable
	}

	return wrapped
}

// gcsCredentialFailureSentinel distinguishes an expired token that could not
// be refreshed (no refresh token) from a refresh that was attempted and failed.
func gcsCredentialFailureSentinel(err error) error {
	switch {
	case provider.IsCredentialsRefreshDisabled(err):
		return provider.ErrCredentialsRefreshDisabled
	case provider.IsCredentialsExpired(err):
		return provider.ErrCredentialsExpired
	case strings.Contains(strings.ToLower(err.Error()), "token expired and refresh token is not set"):
		return provider.ErrCredentialsExpired
	default:
		return provider.ErrCredentialsRefreshFailed
	}
}

func isGCSCredentialRefreshFailure(err error) bool {
	if err == nil {
		return false
	}
	if provider.IsCredentialsRefreshFailed(err) {
		return true
	}
	if gcsTokenFetchNotRejected(err) {
		return false
	}
	if gcsTokenEndpointRejected(err) {
		return true
	}
	for err != nil {
		msg := strings.ToLower(err.Error())
		switch {
		case strings.Contains(msg, "failed to refresh") && strings.Contains(msg, "credential"),
			strings.Contains(msg, "token expired and refresh token is not set"):
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

// gcsTokenEndpointRejected reports a token endpoint that answered with a
// client error, for example invalid_grant on a revoked or expired refresh
// token. Such a rejection does not go away on retry.
func gcsTokenEndpointRejected(err error) bool {
	var authErr *auth.Error
	if errors.As(err, &authErr) {
		return isGCSTokenRejectionStatus(authErr.Response)
	}
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) {
		return isGCSTokenRejectionStatus(retrieveErr.Response)
	}
	return false
}

// gcsTokenFetchNotRejected reports a token fetch that failed without a
// rejection: a transport failure, or a token endpoint answer that is a server
// error, a timeout or throttling. Those keep their transient or unavailable
// classification instead of becoming credential failures.
func gcsTokenFetchNotRejected(err error) bool {
	if transfer.IsTransientNetworkError(err) {
		return true
	}
	var authErr *auth.Error
	if errors.As(err, &authErr) {
		return !isGCSTokenRejectionStatus(authErr.Response)
	}
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) {
		return !isGCSTokenRejectionStatus(retrieveErr.Response)
	}
	return false
}

// gcsTokenEndpointStatus returns the HTTP status of a token endpoint answer
// carried by an auth library error, or 0 when there is none.
func gcsTokenEndpointStatus(err error) int {
	var authErr *auth.Error
	if errors.As(err, &authErr) && authErr.Response != nil {
		return authErr.Response.StatusCode
	}
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) && retrieveErr.Response != nil {
		return retrieveErr.Response.StatusCode
	}
	return 0
}

func isGCSTokenRejectionStatus(resp *http.Response) bool {
	if resp == nil {
		return false
	}
	code := resp.StatusCode
	return code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests
}

func isGCSThrottleError(err *googleapi.Error) bool {
	if err == nil {
		return false
	}
	for _, item := range err.Errors {
		if isGCSThrottleReason(item.Reason) || isGCSThrottleReason(item.Message) {
			return true
		}
	}
	return isGCSThrottleReason(err.Message) || isGCSThrottleReason(err.Body)
}

func isGCSThrottleReason(value string) bool {
	normalized := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(value), "_", ""))
	switch normalized {
	case "ratelimitexceeded", "userratelimitexceeded", "quotaexceeded", "resourceexhausted":
		return true
	default:
		return strings.Contains(normalized, "resourceexhausted")
	}
}

func isGCSPreconditionFailure(err error) bool {
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusPreconditionFailed {
		return true
	}
	errMsg := err.Error()
	return strings.Contains(errMsg, "Precondition") || strings.Contains(errMsg, "conditionNotMet") || strings.Contains(errMsg, " 412")
}

func objectSummaryFromAttrs(attrs *storage.ObjectAttrs) provider.ObjectSummary {
	if attrs == nil {
		return provider.ObjectSummary{}
	}
	// GCS attrs.Etag is an opaque HTTP/JSON resource generation validator rather
	// than a cross-object content hash, so ETagContentDigest remains empty.
	return provider.ObjectSummary{
		Key:          attrs.Name,
		Size:         attrs.Size,
		SizeKnown:    attrs.Size >= 0,
		ETag:         attrs.Etag,
		Revision:     generationString(attrs.Generation),
		LastModified: attrs.Updated,
		StorageClass: attrs.StorageClass,
	}
}

func objectMetaFromAttrs(attrs *storage.ObjectAttrs) *provider.ObjectMeta {
	if attrs == nil {
		return &provider.ObjectMeta{ETagDigestDisqualified: true}
	}
	return &provider.ObjectMeta{
		ObjectSummary:          objectSummaryFromAttrs(attrs),
		Version:                generationString(attrs.Generation),
		ContentType:            attrs.ContentType,
		Metadata:               cloneStringMap(attrs.Metadata),
		StorageClass:           attrs.StorageClass,
		ETagDigestDisqualified: true,
	}
}

func generationString(generation int64) string {
	if generation == 0 {
		return ""
	}
	return strconv.FormatInt(generation, 10)
}

func putResultFromAttrs(attrs *storage.ObjectAttrs) provider.PutResult {
	if attrs == nil {
		return provider.PutResult{}
	}
	return provider.PutResult{
		ETag:    attrs.Etag,
		Version: generationString(attrs.Generation),
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func clampMaxKeys(requested int, providerDefault int) int {
	maxKeys := requested
	if maxKeys <= 0 {
		maxKeys = providerDefault
	}
	if maxKeys <= 0 {
		maxKeys = DefaultMaxKeys
	}
	if maxKeys > MaxAllowedKeys {
		maxKeys = MaxAllowedKeys
	}
	return maxKeys
}
