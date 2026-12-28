package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// Provider implements provider.Provider for AWS S3 and S3-compatible storage.
type Provider struct {
	client         *s3.Client
	bucket         string
	customEndpoint bool
	maxKeys        int
	anonymous      bool
}

// Ensure Provider implements the interfaces.
var (
	_ provider.Provider                       = (*Provider)(nil)
	_ provider.ObjectGetter                   = (*Provider)(nil)
	_ provider.VersionedGetter                = (*Provider)(nil)
	_ provider.ObjectPutter                   = (*Provider)(nil)
	_ provider.ConditionalPutter              = (*Provider)(nil)
	_ provider.MetadataAwarePutter            = (*Provider)(nil)
	_ provider.ObjectDeleter                  = (*Provider)(nil)
	_ provider.MultipartUploader              = (*Provider)(nil)
	_ provider.ConditionalMultipartCompleter  = (*Provider)(nil)
	_ provider.MetadataAwareMultipartUploader = (*Provider)(nil)
	_ provider.PrefixLister                   = (*Provider)(nil)
	_ provider.DelimiterLister                = (*Provider)(nil)
)

// New creates a new S3 provider with the given configuration.
//
// The provider uses AWS SDK v2's default credential chain unless explicit
// credentials are provided in the config.
func New(ctx context.Context, cfg Config) (*Provider, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	awsCfg, err := loadAWSConfig(ctx, cfg)
	if err != nil {
		return nil, wrapS3Error("New", cfg.Bucket, "", err)
	}

	s3Opts := []func(*s3.Options){
		func(o *s3.Options) {
			applyS3ClientOptions(o, cfg)
		},
	}

	client := s3.NewFromConfig(awsCfg, s3Opts...)

	maxKeys := cfg.MaxKeys
	if maxKeys <= 0 {
		maxKeys = DefaultMaxKeys
	}

	return &Provider{
		client:         client,
		bucket:         cfg.Bucket,
		customEndpoint: strings.TrimSpace(cfg.Endpoint) != "",
		maxKeys:        maxKeys,
		anonymous:      cfg.Anonymous,
	}, nil
}

func applyS3ClientOptions(o *s3.Options, cfg Config) {
	if cfg.ForcePathStyle {
		o.UsePathStyle = true
	}

	if cfg.Endpoint != "" {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
	}

	// Ranged GETs (on AWS too) and S3-compatible providers return no response
	// checksum the SDK can validate. gonimbus hashes payloads itself, so the
	// SDK's "not validating" log line is noise on stderr for every endpoint.
	o.DisableLogOutputChecksumValidationSkipped = true
}

// loadAWSConfig builds the AWS configuration with appropriate credentials.
func loadAWSConfig(ctx context.Context, cfg Config) (aws.Config, error) {
	var opts []func(*config.LoadOptions) error

	// Only apply explicit region if user set one in config.
	// Let SDK resolve from env/profile first.
	if cfg.Region != "" {
		opts = append(opts, config.WithRegion(cfg.Region))
	}

	var credsProvider aws.CredentialsProvider
	switch {
	case cfg.Anonymous:
		credsProvider = aws.AnonymousCredentials{}
	case cfg.CredentialsProvider != nil:
		credsProvider = cfg.CredentialsProvider
	case cfg.AccessKeyID != "" && cfg.SecretAccessKey != "":
		credsProvider = credentials.NewStaticCredentialsProvider(
			cfg.AccessKeyID,
			cfg.SecretAccessKey,
			"", // session token (empty for long-term credentials)
		)
	case cfg.Profile != "":
		opts = append(opts, config.WithSharedConfigProfile(cfg.Profile))
	}

	if credsProvider != nil {
		opts = append(opts, config.WithCredentialsProvider(credsProvider))
	}
	if httpClient := transportTunedHTTPClient(cfg); httpClient != nil {
		opts = append(opts, config.WithHTTPClient(httpClient))
	}
	if cfg.NoCredentialRefresh {
		opts = append(opts, NoCredentialRefreshLoadOption())
	}

	awsCfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return aws.Config{}, err
	}

	// Apply region defaulting logic
	awsCfg.Region = resolveRegion(cfg.Region, cfg.Endpoint, awsCfg.Region)

	return awsCfg, nil
}

func transportTunedHTTPClient(cfg Config) aws.HTTPClient {
	if cfg.MaxIdleConnsPerHost <= 0 && cfg.MaxConnsPerHost <= 0 {
		return nil
	}
	return awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		if cfg.MaxIdleConnsPerHost > 0 {
			tr.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost
			if tr.MaxIdleConns < cfg.MaxIdleConnsPerHost {
				tr.MaxIdleConns = cfg.MaxIdleConnsPerHost
			}
		}
		if cfg.MaxConnsPerHost > 0 {
			tr.MaxConnsPerHost = cfg.MaxConnsPerHost
		}
	})
}

// List returns a page of objects with the given prefix.
func (p *Provider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	maxKeys := clampMaxKeys(opts.MaxKeys, p.maxKeys)

	input := &s3.ListObjectsV2Input{
		Bucket:  aws.String(p.bucket),
		MaxKeys: aws.Int32(int32(maxKeys)), // #nosec G115 -- maxKeys clamped to MaxAllowedKeys (1000) by clampMaxKeys
	}

	if opts.Prefix != "" {
		input.Prefix = aws.String(opts.Prefix)
	}

	if opts.ContinuationToken != "" {
		input.ContinuationToken = aws.String(opts.ContinuationToken)
	}

	output, err := p.client.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, p.wrapError("List", "", err)
	}
	if err := p.checkListContinuation("List", opts.ContinuationToken, output); err != nil {
		return nil, err
	}

	objects := make([]provider.ObjectSummary, 0, len(output.Contents))
	for _, obj := range output.Contents {
		size, sizeKnown := s3MeasuredSize(obj.Size)
		etag := cleanETag(aws.ToString(obj.ETag))
		objects = append(objects, provider.ObjectSummary{
			Key:          aws.ToString(obj.Key),
			Size:         size,
			SizeKnown:    sizeKnown,
			ETag:         etag,
			LastModified: aws.ToTime(obj.LastModified),
			StorageClass: string(obj.StorageClass),
		})
	}

	result := &provider.ListResult{
		Objects:     objects,
		IsTruncated: aws.ToBool(output.IsTruncated),
	}

	if output.NextContinuationToken != nil {
		result.ContinuationToken = *output.NextContinuationToken
	}

	return result, nil
}

func (p *Provider) ListWithDelimiter(ctx context.Context, opts provider.ListWithDelimiterOptions) (*provider.ListWithDelimiterResult, error) {
	maxKeys := clampMaxKeys(opts.MaxKeys, p.maxKeys)

	input := &s3.ListObjectsV2Input{
		Bucket:    aws.String(p.bucket),
		Delimiter: aws.String(opts.Delimiter),
		MaxKeys:   aws.Int32(int32(maxKeys)), // #nosec G115 -- maxKeys clamped to MaxAllowedKeys (1000) by clampMaxKeys
	}

	if opts.Prefix != "" {
		input.Prefix = aws.String(opts.Prefix)
	}

	if opts.ContinuationToken != "" {
		input.ContinuationToken = aws.String(opts.ContinuationToken)
	}

	out, err := p.client.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, p.wrapError("ListWithDelimiter", "", err)
	}
	if err := p.checkListContinuation("ListWithDelimiter", opts.ContinuationToken, out); err != nil {
		return nil, err
	}

	objects := make([]provider.ObjectSummary, 0, len(out.Contents))
	for _, obj := range out.Contents {
		size, sizeKnown := s3MeasuredSize(obj.Size)
		etag := cleanETag(aws.ToString(obj.ETag))
		objects = append(objects, provider.ObjectSummary{
			Key:          aws.ToString(obj.Key),
			Size:         size,
			SizeKnown:    sizeKnown,
			ETag:         etag,
			LastModified: aws.ToTime(obj.LastModified),
			StorageClass: string(obj.StorageClass),
		})
	}

	prefixes := make([]string, 0, len(out.CommonPrefixes))
	for _, cp := range out.CommonPrefixes {
		prefixes = append(prefixes, aws.ToString(cp.Prefix))
	}

	res := &provider.ListWithDelimiterResult{
		Objects:        objects,
		CommonPrefixes: prefixes,
		IsTruncated:    aws.ToBool(out.IsTruncated),
	}
	if out.NextContinuationToken != nil {
		res.ContinuationToken = *out.NextContinuationToken
	}
	return res, nil
}

func (p *Provider) ListCommonPrefixes(ctx context.Context, opts provider.ListCommonPrefixesOptions) (*provider.ListCommonPrefixesResult, error) {
	maxKeys := clampMaxKeys(opts.MaxKeys, p.maxKeys)

	input := &s3.ListObjectsV2Input{
		Bucket:    aws.String(p.bucket),
		Delimiter: aws.String(opts.Delimiter),
		MaxKeys:   aws.Int32(int32(maxKeys)), // #nosec G115 -- maxKeys clamped to MaxAllowedKeys (1000) by clampMaxKeys
	}

	if opts.Prefix != "" {
		input.Prefix = aws.String(opts.Prefix)
	}

	if opts.ContinuationToken != "" {
		input.ContinuationToken = aws.String(opts.ContinuationToken)
	}

	out, err := p.client.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, p.wrapError("ListCommonPrefixes", "", err)
	}
	if err := p.checkListContinuation("ListCommonPrefixes", opts.ContinuationToken, out); err != nil {
		return nil, err
	}

	prefixes := make([]string, 0, len(out.CommonPrefixes))
	for _, cp := range out.CommonPrefixes {
		prefixes = append(prefixes, aws.ToString(cp.Prefix))
	}

	res := &provider.ListCommonPrefixesResult{
		Prefixes:    prefixes,
		IsTruncated: aws.ToBool(out.IsTruncated),
	}
	if out.NextContinuationToken != nil {
		res.ContinuationToken = *out.NextContinuationToken
	}
	return res, nil
}

// Head returns metadata for a single object.
func (p *Provider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	input := &s3.HeadObjectInput{
		Bucket: aws.String(p.bucket),
		Key:    aws.String(key),
	}

	output, err := p.client.HeadObject(ctx, input)
	if err != nil {
		return nil, p.wrapError("Head", key, err)
	}

	headSize, headSizeKnown := s3MeasuredSize(output.ContentLength)
	headETag := cleanETag(aws.ToString(output.ETag))
	headDigest, headDisqualified := p.s3ObjectETagEvidence(headETag, output.ServerSideEncryption, output.SSEKMSKeyId, output.SSECustomerAlgorithm)
	meta := &provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:               key,
			Size:              headSize,
			SizeKnown:         headSizeKnown,
			ETag:              headETag,
			ETagContentDigest: headDigest,
			Revision:          aws.ToString(output.VersionId),
			LastModified:      aws.ToTime(output.LastModified),
		},
		Version:                aws.ToString(output.VersionId),
		ContentType:            aws.ToString(output.ContentType),
		Metadata:               output.Metadata,
		StorageClass:           normalizeStorageClassString(string(output.StorageClass)),
		ArchiveStatus:          string(output.ArchiveStatus),
		RestoreState:           parseRestoreState(aws.ToString(output.Restore), time.Now().UTC()),
		RestoreExpiry:          parseRestoreExpiry(aws.ToString(output.Restore)),
		ServerSideEncryption:   string(output.ServerSideEncryption),
		ETagDigestDisqualified: headDisqualified,
	}

	return meta, nil
}

// HeadRevision returns metadata for exactly the admitted native version or ETag
// without falling back to an unversioned HEAD of the current object.
func (p *Provider) HeadRevision(ctx context.Context, key string, revision provider.SourceRevision) (*provider.ObjectMeta, error) {
	if err := revision.Validate(); err != nil {
		return nil, err
	}
	input := &s3.HeadObjectInput{
		Bucket: aws.String(p.bucket),
		Key:    aws.String(key),
	}
	switch revision.Kind {
	case provider.RevisionNative:
		if strings.TrimSpace(revision.Value) == "null" {
			return nil, fmt.Errorf("%w: S3 null version ID is not an immutable revision", provider.ErrReplayUnverifiable)
		}
		input.VersionId = aws.String(revision.Value)
	case provider.RevisionETag:
		input.IfMatch = aws.String(conditionETag(revision.Value))
	default:
		return nil, provider.ErrReplayUnverifiable
	}

	output, err := p.client.HeadObject(ctx, input)
	if err != nil {
		wrapped := p.wrapError("HeadRevision", key, err)
		if isPreconditionFailure(err) {
			return nil, &provider.ProviderError{
				Op:       "HeadRevision",
				Provider: provider.ProviderS3,
				Bucket:   p.bucket,
				Key:      key,
				Err:      errors.Join(provider.ErrSourceChanged, err),
			}
		}
		// HTTP HEAD responses have no XML body, so S3/MinIO report a missing
		// versionId as HTTP 404 (NotFound) as well as NoSuchVersion on some endpoints.
		if revision.Kind == provider.RevisionNative && (isNoSuchVersion(err) || provider.IsNotFound(wrapped)) {
			if _, headErr := p.Head(ctx, key); headErr != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if provider.IsNotFound(headErr) {
					return nil, &provider.ProviderError{
						Op:       "HeadRevision",
						Provider: provider.ProviderS3,
						Bucket:   p.bucket,
						Key:      key,
						Err:      provider.ErrNotFound,
					}
				}
			}
			return nil, &provider.ProviderError{
				Op:       "HeadRevision",
				Provider: provider.ProviderS3,
				Bucket:   p.bucket,
				Key:      key,
				Err:      errors.Join(provider.ErrSourceChanged, err),
			}
		}
		return nil, wrapped
	}

	headSize, headSizeKnown := s3MeasuredSize(output.ContentLength)
	headETag := cleanETag(aws.ToString(output.ETag))
	headDigest, headDisqualified := p.s3ObjectETagEvidence(headETag, output.ServerSideEncryption, output.SSEKMSKeyId, output.SSECustomerAlgorithm)
	meta := &provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:               key,
			Size:              headSize,
			SizeKnown:         headSizeKnown,
			ETag:              headETag,
			ETagContentDigest: headDigest,
			Revision:          aws.ToString(output.VersionId),
			LastModified:      aws.ToTime(output.LastModified),
		},
		Version:                aws.ToString(output.VersionId),
		ContentType:            aws.ToString(output.ContentType),
		Metadata:               output.Metadata,
		StorageClass:           normalizeStorageClassString(string(output.StorageClass)),
		ArchiveStatus:          string(output.ArchiveStatus),
		RestoreState:           parseRestoreState(aws.ToString(output.Restore), time.Now().UTC()),
		RestoreExpiry:          parseRestoreExpiry(aws.ToString(output.Restore)),
		ServerSideEncryption:   string(output.ServerSideEncryption),
		ETagDigestDisqualified: headDisqualified,
	}
	if revision.Kind == provider.RevisionETag && meta.ETag != cleanETag(revision.Value) {
		return nil, &provider.ProviderError{
			Op:       "HeadRevision",
			Provider: provider.ProviderS3,
			Bucket:   p.bucket,
			Key:      key,
			Err:      provider.ErrSourceChanged,
		}
	}
	if revision.Kind == provider.RevisionNative && meta.Version != revision.Value {
		return nil, &provider.ProviderError{
			Op:       "HeadRevision",
			Provider: provider.ProviderS3,
			Bucket:   p.bucket,
			Key:      key,
			Err:      observedSourceRevisionError{etag: meta.ETag, version: meta.Version},
		}
	}
	return meta, nil
}

type observedSourceRevisionError struct {
	etag    string
	version string
}

func (e observedSourceRevisionError) Error() string { return provider.ErrSourceChanged.Error() }
func (e observedSourceRevisionError) Unwrap() error { return provider.ErrSourceChanged }
func (e observedSourceRevisionError) ObservedSourceRevision() (string, string) {
	return e.etag, e.version
}

// GetObject downloads an object as a stream.
//
// Caller must close the returned body.
func (p *Provider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	out, err := p.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(p.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, 0, p.wrapError("GetObject", key, err)
	}
	return out.Body, aws.ToInt64(out.ContentLength), nil
}

// GetObjectVersioned downloads an object and returns the version metadata from
// the same S3 GetObject response.
func (p *Provider) GetObjectVersioned(ctx context.Context, key string) (io.ReadCloser, provider.ObjectMeta, error) {
	out, err := p.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(p.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, provider.ObjectMeta{}, p.wrapError("GetObjectVersioned", key, err)
	}
	verSize, verSizeKnown := s3MeasuredSize(out.ContentLength)
	verETag := cleanETag(aws.ToString(out.ETag))
	verDigest, verDisqualified := p.s3ObjectETagEvidence(verETag, out.ServerSideEncryption, out.SSEKMSKeyId, out.SSECustomerAlgorithm)
	meta := provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:               key,
			Size:              verSize,
			SizeKnown:         verSizeKnown,
			ETag:              verETag,
			ETagContentDigest: verDigest,
			LastModified:      aws.ToTime(out.LastModified),
		},
		Version:                aws.ToString(out.VersionId),
		ContentType:            aws.ToString(out.ContentType),
		Metadata:               out.Metadata,
		StorageClass:           normalizeStorageClassString(string(out.StorageClass)),
		ServerSideEncryption:   string(out.ServerSideEncryption),
		ETagDigestDisqualified: verDisqualified,
	}
	return out.Body, meta, nil
}

// GetObjectRevision downloads exactly the admitted native version or ETag.
func (p *Provider) GetObjectRevision(ctx context.Context, key string, revision provider.SourceRevision) (io.ReadCloser, provider.ObjectMeta, error) {
	if err := revision.Validate(); err != nil {
		return nil, provider.ObjectMeta{}, err
	}
	input := &s3.GetObjectInput{Bucket: aws.String(p.bucket), Key: aws.String(key)}
	switch revision.Kind {
	case provider.RevisionNative:
		if strings.TrimSpace(revision.Value) == "null" {
			return nil, provider.ObjectMeta{}, fmt.Errorf("%w: S3 null version ID is not an immutable revision", provider.ErrReplayUnverifiable)
		}
		input.VersionId = aws.String(revision.Value)
	case provider.RevisionETag:
		input.IfMatch = aws.String(conditionETag(revision.Value))
	default:
		return nil, provider.ObjectMeta{}, provider.ErrReplayUnverifiable
	}
	out, err := p.client.GetObject(ctx, input)
	if err != nil {
		wrapped := p.wrapError("GetObjectRevision", key, err)
		if isPreconditionFailure(err) {
			return nil, provider.ObjectMeta{}, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderS3,
				Bucket:   p.bucket,
				Key:      key,
				Err:      errors.Join(provider.ErrSourceChanged, err),
			}
		}
		if revision.Kind == provider.RevisionNative && isNoSuchVersion(err) {
			if _, headErr := p.Head(ctx, key); headErr != nil {
				if ctx.Err() != nil {
					return nil, provider.ObjectMeta{}, ctx.Err()
				}
				if provider.IsNotFound(headErr) {
					return nil, provider.ObjectMeta{}, &provider.ProviderError{
						Op:       "GetObjectRevision",
						Provider: provider.ProviderS3,
						Bucket:   p.bucket,
						Key:      key,
						Err:      provider.ErrNotFound,
					}
				}
			}
			return nil, provider.ObjectMeta{}, &provider.ProviderError{
				Op:       "GetObjectRevision",
				Provider: provider.ProviderS3,
				Bucket:   p.bucket,
				Key:      key,
				Err:      errors.Join(provider.ErrSourceChanged, err),
			}
		}
		return nil, provider.ObjectMeta{}, wrapped
	}
	getRevSize, getRevSizeKnown := s3MeasuredSize(out.ContentLength)
	getRevETag := cleanETag(aws.ToString(out.ETag))
	getRevDigest, getRevDisqualified := p.s3ObjectETagEvidence(getRevETag, out.ServerSideEncryption, out.SSEKMSKeyId, out.SSECustomerAlgorithm)
	meta := provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:               key,
			Size:              getRevSize,
			SizeKnown:         getRevSizeKnown,
			ETag:              getRevETag,
			ETagContentDigest: getRevDigest,
			Revision:          aws.ToString(out.VersionId),
			LastModified:      aws.ToTime(out.LastModified),
		},
		Version:                aws.ToString(out.VersionId),
		ContentType:            aws.ToString(out.ContentType),
		Metadata:               out.Metadata,
		StorageClass:           normalizeStorageClassString(string(out.StorageClass)),
		ServerSideEncryption:   string(out.ServerSideEncryption),
		ETagDigestDisqualified: getRevDisqualified,
	}
	if revision.Kind == provider.RevisionETag && meta.ETag != cleanETag(revision.Value) {
		_ = out.Body.Close()
		return nil, provider.ObjectMeta{}, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderS3,
			Bucket:   p.bucket,
			Key:      key,
			Err:      provider.ErrSourceChanged,
		}
	}
	if revision.Kind == provider.RevisionNative && meta.Version != revision.Value {
		_ = out.Body.Close()
		return nil, provider.ObjectMeta{}, &provider.ProviderError{
			Op:       "GetObjectRevision",
			Provider: provider.ProviderS3,
			Bucket:   p.bucket,
			Key:      key,
			Err:      observedSourceRevisionError{etag: meta.ETag, version: meta.Version},
		}
	}
	return out.Body, meta, nil
}

// GetRange downloads an object byte range as a stream.
//
// Caller must close the returned body.
func (p *Provider) GetRange(ctx context.Context, key string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	rangeHeader := fmt.Sprintf("bytes=%d-%d", start, endInclusive)
	out, err := p.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(p.bucket), Key: aws.String(key), Range: aws.String(rangeHeader)})
	if err != nil {
		return nil, 0, p.wrapError("GetRange", key, err)
	}
	return out.Body, aws.ToInt64(out.ContentLength), nil
}

// PutObject uploads an object.
//
// This is used for write-probe preflight and future transfer operations.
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

func (p *Provider) PutObjectResultWithOptions(ctx context.Context, key string, body io.Reader, contentLength int64, opts provider.PutOptions) (provider.PutResult, error) {
	if err := p.guardWrite("PutObject", key); err != nil {
		return provider.PutResult{}, err
	}

	input := &s3.PutObjectInput{
		Bucket:        aws.String(p.bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: &contentLength,
	}
	applyPutOptions(input, opts)

	out, err := p.client.PutObject(ctx, input)
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObject", key, err)
	}
	return provider.PutResult{ETag: cleanETag(aws.ToString(out.ETag)), Version: aws.ToString(out.VersionId)}, nil
}

// Compile-time assertions that the declared conditional-write capabilities are
// backed by the callable interfaces the reflow authority requires (guards adapter
// drift between the declaration and the method set).
var (
	_ provider.ConditionalCapabilityReporter = (*Provider)(nil)
	_ provider.ConditionalPutter             = (*Provider)(nil)
	_ provider.ConditionalMultipartCompleter = (*Provider)(nil)
)

// ConditionalWriteCapabilities declares the conditional-write predicates this
// S3 adapter honors: IfAbsent (If-None-Match: *), IfMatch (If-Match: etag) on
// both single-PUT and conditional multipart completion. The remote endpoint
// behind a custom Endpoint remains the documented trust boundary.
func (p *Provider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return provider.ConditionalWriteCapabilities{
		IfAbsent:                       true,
		IfMatchETag:                    true,
		ConditionalMultipartCompletion: true,
	}
}

func (p *Provider) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	return p.PutObjectConditionalWithOptions(ctx, key, body, contentLength, precond, provider.PutOptions{})
}

func (p *Provider) PutObjectConditionalWithOptions(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition, opts provider.PutOptions) (provider.PutResult, error) {
	if err := p.guardWrite("PutObjectConditional", key); err != nil {
		return provider.PutResult{}, err
	}

	if err := precond.Validate(); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}

	input := &s3.PutObjectInput{
		Bucket:        aws.String(p.bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: &contentLength,
	}
	applyPutOptions(input, opts)
	if precond.IfAbsent {
		input.IfNoneMatch = aws.String("*")
	} else if precond.IfMatchETag != nil {
		input.IfMatch = aws.String(conditionETag(*precond.IfMatchETag))
	}

	out, err := p.client.PutObject(ctx, input)
	if err != nil {
		return provider.PutResult{}, p.wrapConditionalPutError(key, precond, err)
	}
	return provider.PutResult{
		ETag:    cleanETag(aws.ToString(out.ETag)),
		Version: aws.ToString(out.VersionId),
	}, nil
}

// DeleteObject deletes an object.
//
// This is used for write-probe preflight and future move operations.
func (p *Provider) DeleteObject(ctx context.Context, key string) error {
	if err := p.guardWrite("DeleteObject", key); err != nil {
		return err
	}

	_, err := p.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(p.bucket), Key: aws.String(key)})
	if err != nil {
		return p.wrapError("DeleteObject", key, err)
	}
	return nil
}

// CreateMultipartUpload starts a multipart upload.
//
// This is used for minimal-side-effect write probes.
func (p *Provider) CreateMultipartUpload(ctx context.Context, key string) (string, error) {
	return p.CreateMultipartUploadWithOptions(ctx, key, provider.PutOptions{})
}

func (p *Provider) CreateMultipartUploadWithOptions(ctx context.Context, key string, opts provider.PutOptions) (string, error) {
	if err := p.guardWrite("CreateMultipartUpload", key); err != nil {
		return "", err
	}

	input := &s3.CreateMultipartUploadInput{Bucket: aws.String(p.bucket), Key: aws.String(key)}
	applyMultipartOptions(input, opts)
	out, err := p.client.CreateMultipartUpload(ctx, input)
	if err != nil {
		return "", p.wrapError("CreateMultipartUpload", key, err)
	}
	return aws.ToString(out.UploadId), nil
}

func (p *Provider) UploadPart(ctx context.Context, key, uploadID string, partNumber int32, body io.Reader, size int64) (provider.PartETag, error) {
	if err := p.guardWrite("UploadPart", key); err != nil {
		return provider.PartETag{}, err
	}

	out, err := p.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        aws.String(p.bucket),
		Key:           aws.String(key),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(partNumber),
		Body:          body,
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return provider.PartETag{}, p.wrapError("UploadPart", key, err)
	}
	return provider.PartETag{PartNumber: partNumber, ETag: cleanETag(aws.ToString(out.ETag))}, nil
}

func (p *Provider) CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []provider.PartETag) (provider.PutResult, error) {
	return p.completeMultipartUpload(ctx, key, uploadID, parts, provider.PutPrecondition{})
}

func (p *Provider) CompleteMultipartUploadConditional(ctx context.Context, key, uploadID string, parts []provider.PartETag, precond provider.PutPrecondition) (provider.PutResult, error) {
	if err := p.guardWrite("CompleteMultipartUpload", key); err != nil {
		return provider.PutResult{}, err
	}

	if err := precond.Validate(); err != nil {
		return provider.PutResult{}, p.wrapError("CompleteMultipartUpload", key, err)
	}
	return p.completeMultipartUpload(ctx, key, uploadID, parts, precond)
}

func (p *Provider) completeMultipartUpload(ctx context.Context, key, uploadID string, parts []provider.PartETag, precond provider.PutPrecondition) (provider.PutResult, error) {
	if err := p.guardWrite("CompleteMultipartUpload", key); err != nil {
		return provider.PutResult{}, err
	}

	input := &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(p.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: make([]types.CompletedPart, 0, len(parts)),
		},
	}
	for _, part := range parts {
		input.MultipartUpload.Parts = append(input.MultipartUpload.Parts, types.CompletedPart{
			ETag:       aws.String(conditionETag(part.ETag)),
			PartNumber: aws.Int32(part.PartNumber),
		})
	}
	if precond.IfAbsent {
		input.IfNoneMatch = aws.String("*")
	} else if precond.IfMatchETag != nil {
		input.IfMatch = aws.String(conditionETag(*precond.IfMatchETag))
	}

	out, err := p.client.CompleteMultipartUpload(ctx, input)
	if err != nil {
		if precond.IfAbsent || precond.IfMatchETag != nil {
			return provider.PutResult{}, p.wrapConditionalPutError(key, precond, err)
		}
		return provider.PutResult{}, p.wrapError("CompleteMultipartUpload", key, err)
	}
	return provider.PutResult{
		ETag:    cleanETag(aws.ToString(out.ETag)),
		Version: aws.ToString(out.VersionId),
	}, nil
}

// AbortMultipartUpload aborts a multipart upload.
func (p *Provider) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	if err := p.guardWrite("AbortMultipartUpload", key); err != nil {
		return err
	}

	_, err := p.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(p.bucket), Key: aws.String(key), UploadId: aws.String(uploadID)})
	if err != nil {
		return p.wrapError("AbortMultipartUpload", key, err)
	}
	return nil
}

// Close releases any resources held by the provider.
// The S3 client doesn't require explicit cleanup, but this satisfies the interface.
func (p *Provider) Close() error {
	return nil
}

// PutObjectEmpty uploads a 0-byte object.
//
// This helper exists for probe operations.
func (p *Provider) PutObjectEmpty(ctx context.Context, key string) error {
	return p.PutObject(ctx, key, bytes.NewReader(nil), 0)
}

// guardWrite is the fail-closed chokepoint for anonymous providers. Every new
// S3 mutating method must call it before constructing or issuing a request, and
// TestAnonymousWriteMethodsFailClosedBeforeRequest must gain a row for that
// method.
func (p *Provider) guardWrite(op, key string) error {
	if !p.anonymous {
		return nil
	}
	return &provider.ProviderError{
		Op:       op,
		Provider: provider.ProviderS3,
		Bucket:   p.bucket,
		Key:      key,
		Err:      errors.Join(provider.ErrAccessDenied, provider.ErrAnonymousReadOnly),
	}
}

// checkListContinuation refuses a ListObjectsV2 page that reports truncation
// without a usable next token. Callers stop paging when the token is empty, so
// passing such a page through would end the listing early and present a
// partial result as complete.
func (p *Provider) checkListContinuation(op, requestToken string, out *s3.ListObjectsV2Output) error {
	if !aws.ToBool(out.IsTruncated) {
		return nil
	}
	next := aws.ToString(out.NextContinuationToken)
	var detail error
	switch next {
	case "":
		detail = errors.New("truncated page has no continuation token")
	case requestToken:
		detail = errors.New("continuation token did not advance")
	default:
		return nil
	}
	return &provider.ProviderError{
		Op:       op,
		Provider: provider.ProviderS3,
		Bucket:   p.bucket,
		Err:      errors.Join(provider.ErrIncompleteListing, detail),
	}
}

// wrapError converts S3 errors to provider errors with appropriate sentinel errors.
func (p *Provider) wrapError(op, key string, err error) error {
	return wrapS3Error(op, p.bucket, key, err)
}

func wrapS3Error(op, bucket, key string, err error) error {
	wrapped := &provider.ProviderError{
		Op:       op,
		Provider: provider.ProviderS3,
		Bucket:   bucket,
		Key:      key,
		Err:      err,
	}

	if sentinel := s3CredentialFailureSentinel(err); sentinel != nil {
		wrapped.Err = errors.Join(sentinel, err)
		return wrapped
	}

	// Check for specific S3 error types first
	var notFound *types.NotFound
	var noSuchKey *types.NoSuchKey
	var noSuchBucket *types.NoSuchBucket

	switch {
	case errors.As(err, &notFound), errors.As(err, &noSuchKey):
		wrapped.Err = provider.ErrNotFound
		return wrapped
	case errors.As(err, &noSuchBucket):
		wrapped.Err = provider.ErrBucketNotFound
		return wrapped
	}

	// Check smithy API errors for error codes
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		switch code {
		case "NoSuchKey", "NotFound":
			wrapped.Err = provider.ErrNotFound
		case "NoSuchBucket":
			wrapped.Err = provider.ErrBucketNotFound
		case "AccessDenied", "Forbidden", "AllAccessDisabled", "AccountProblem":
			wrapped.Err = provider.ErrAccessDenied
		case "InvalidAccessKeyId", "SignatureDoesNotMatch", "InvalidToken":
			wrapped.Err = provider.ErrInvalidCredentials
		case "ExpiredToken", "ExpiredTokenException", "TokenRefreshRequired":
			wrapped.Err = provider.ErrCredentialsExpired
		case "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded", "TooManyRequests", "TooManyRequestsException", "RateLimitExceeded":
			wrapped.Err = provider.ErrThrottled
		case "ServiceUnavailable", "InternalError":
			wrapped.Err = provider.ErrProviderUnavailable
		default:
			var respErr interface{ HTTPStatusCode() int }
			if errors.As(err, &respErr) {
				switch respErr.HTTPStatusCode() {
				case http.StatusTooManyRequests:
					if code == "" || code == "429" || code == "UnknownError" {
						wrapped.Err = provider.ErrThrottled
					}
				case http.StatusServiceUnavailable:
					if code == "" || code == "503" || code == "UnknownError" {
						wrapped.Err = provider.ErrProviderUnavailable
					}
				}
			}
		}
		return wrapped
	}

	var respErr interface{ HTTPStatusCode() int }
	if errors.As(err, &respErr) {
		switch respErr.HTTPStatusCode() {
		case http.StatusTooManyRequests:
			wrapped.Err = provider.ErrThrottled
			return wrapped
		case http.StatusServiceUnavailable:
			wrapped.Err = provider.ErrProviderUnavailable
			return wrapped
		}
	}

	// Fallback: check error message for common cases
	errMsg := err.Error()
	switch {
	case strings.Contains(errMsg, "NoSuchKey") || strings.Contains(errMsg, "NotFound") || strings.Contains(errMsg, "404"):
		wrapped.Err = provider.ErrNotFound
	case strings.Contains(errMsg, "NoSuchBucket"):
		wrapped.Err = provider.ErrBucketNotFound
	case strings.Contains(errMsg, "AccessDenied") || strings.Contains(errMsg, "Forbidden") || strings.Contains(errMsg, "403"):
		wrapped.Err = provider.ErrAccessDenied
	case strings.Contains(errMsg, "InvalidAccessKeyId") || strings.Contains(errMsg, "SignatureDoesNotMatch"):
		wrapped.Err = provider.ErrInvalidCredentials
	case strings.Contains(errMsg, "SlowDown") || strings.Contains(errMsg, "Throttling") || strings.Contains(errMsg, "429"):
		wrapped.Err = provider.ErrThrottled
	case strings.Contains(errMsg, "ServiceUnavailable") || strings.Contains(errMsg, "503"):
		wrapped.Err = provider.ErrProviderUnavailable
	}

	return wrapped
}

// s3CredentialFailureSentinel classifies a client-side credential failure as
// refresh disabled, expired (no refresh attempted or possible), or refresh
// failed. It returns nil when err is not a credential failure.
func s3CredentialFailureSentinel(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case provider.IsCredentialsRefreshDisabled(err):
		return provider.ErrCredentialsRefreshDisabled
	case provider.IsCredentialsExpired(err):
		return provider.ErrCredentialsExpired
	}
	var invalidToken *ssocreds.InvalidTokenError
	if errors.As(err, &invalidToken) {
		// The cached SSO token is expired or missing and the profile cannot
		// refresh it.
		return provider.ErrCredentialsExpired
	}
	if !isS3CredentialRefreshFailure(err) {
		return nil
	}
	if hasExpiredWithoutRefreshText(err) {
		return provider.ErrCredentialsExpired
	}
	return provider.ErrCredentialsRefreshFailed
}

// hasExpiredWithoutRefreshText detects the SDK's "expired and cannot be
// refreshed" outcome, where no refresh call was made.
func hasExpiredWithoutRefreshText(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "cached sso token is expired, or not present, and cannot be refreshed")
}

func isS3CredentialRefreshFailure(err error) bool {
	if err == nil {
		return false
	}
	if provider.IsCredentialsRefreshFailed(err) {
		return true
	}
	if hasAWSCredentialCacheRefreshWrapper(err) {
		return true
	}
	return false
}

func hasAWSCredentialCacheRefreshWrapper(err error) bool {
	for err != nil {
		msg := strings.ToLower(err.Error())
		if strings.HasPrefix(msg, "failed to refresh cached credentials,") ||
			strings.HasPrefix(msg, "failed to refresh cached credentials:") {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

func (p *Provider) wrapConditionalPutError(key string, precond provider.PutPrecondition, err error) error {
	wrapped := p.wrapError("PutObjectConditional", key, err)
	if isConditionalRequestConflict(err) {
		if providerErr, ok := wrapped.(*provider.ProviderError); ok {
			providerErr.Err = provider.ErrConditionalRequestConflict
			return providerErr
		}
		return wrapped
	}
	if !isPreconditionFailure(err) {
		return wrapped
	}
	if precond.IfAbsent {
		if providerErr, ok := wrapped.(*provider.ProviderError); ok {
			providerErr.Err = provider.ErrAlreadyExists
			return providerErr
		}
	}
	if precond.IfMatchETag != nil {
		if providerErr, ok := wrapped.(*provider.ProviderError); ok {
			providerErr.Err = provider.ErrPreconditionFailed
			return providerErr
		}
	}
	return wrapped
}

func isConditionalRequestConflict(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		if code == "ConditionalRequestConflict" {
			return true
		}
		// When a structured S3 API error code is present and names another
		// error (e.g. AccessDenied), do not upgrade to conflict from HTTP status
		// or error text.
		if code != "" && code != "409" && code != "Conflict" {
			return false
		}
	}
	var respErr interface{ HTTPStatusCode() int }
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode() == http.StatusConflict
	}
	return false
}

func isPreconditionFailure(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		switch code {
		case "PreconditionFailed", "PreconditionFailedException":
			return true
		case "", "412":
			// Fall through to structured HTTP status check when the API code is
			// absent or numeric-only.
		default:
			return false
		}
	}
	var respErr interface{ HTTPStatusCode() int }
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode() == http.StatusPreconditionFailed
	}
	return false
}

func isNoSuchVersion(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchVersion" {
		return true
	}
	return strings.Contains(err.Error(), "NoSuchVersion")
}

// cleanETag removes surrounding quotes from an ETag value.
// S3 returns ETags with quotes, e.g., "d41d8cd98f00b204e9800998ecf8427e".
func cleanETag(etag string) string {
	return strings.Trim(etag, "\"")
}

func applyPutOptions(input *s3.PutObjectInput, opts provider.PutOptions) {
	if len(opts.UserMetadata) > 0 {
		input.Metadata = opts.UserMetadata
	}
	if opts.ContentType != "" {
		input.ContentType = aws.String(opts.ContentType)
	}
	if opts.StorageClass != "" {
		input.StorageClass = types.StorageClass(opts.StorageClass)
	}
}

func applyMultipartOptions(input *s3.CreateMultipartUploadInput, opts provider.PutOptions) {
	if len(opts.UserMetadata) > 0 {
		input.Metadata = opts.UserMetadata
	}
	if opts.ContentType != "" {
		input.ContentType = aws.String(opts.ContentType)
	}
	if opts.StorageClass != "" {
		input.StorageClass = types.StorageClass(opts.StorageClass)
	}
}

func normalizeStorageClassString(storageClass string) string {
	if storageClass == "" {
		return "STANDARD"
	}
	return storageClass
}

func parseRestoreState(restoreHeader string, now time.Time) string {
	restoreHeader = strings.TrimSpace(restoreHeader)
	if restoreHeader == "" {
		return ""
	}
	lower := strings.ToLower(restoreHeader)
	switch {
	case strings.Contains(lower, `ongoing-request="true"`):
		return "ongoing"
	case strings.Contains(lower, `ongoing-request="false"`):
		expiry := parseRestoreExpiry(restoreHeader)
		if expiry != nil && !expiry.After(now) {
			return "expired"
		}
		return "completed"
	default:
		return "unknown"
	}
}

func parseRestoreExpiry(restoreHeader string) *time.Time {
	restoreHeader = strings.TrimSpace(restoreHeader)
	if restoreHeader == "" {
		return nil
	}
	const marker = `expiry-date="`
	start := strings.Index(strings.ToLower(restoreHeader), marker)
	if start < 0 {
		return nil
	}
	start += len(marker)
	end := strings.Index(restoreHeader[start:], `"`)
	if end < 0 {
		return nil
	}
	raw := restoreHeader[start : start+end]
	for _, layout := range []string{time.RFC1123, time.RFC1123Z, time.RFC850} {
		if parsed, err := time.Parse(layout, raw); err == nil {
			utc := parsed.UTC()
			return &utc
		}
	}
	return nil
}

func conditionETag(etag string) string {
	etag = strings.TrimSpace(etag)
	if strings.HasPrefix(etag, "\"") || strings.HasPrefix(etag, "W/\"") {
		return etag
	}
	return `"` + etag + `"`
}

// clampMaxKeys applies defaults and limits to maxKeys values.
// If requested is <= 0, uses providerDefault. Result is clamped to MaxAllowedKeys.
func clampMaxKeys(requested, providerDefault int) int {
	if requested <= 0 {
		requested = providerDefault
	}
	if requested > MaxAllowedKeys {
		return MaxAllowedKeys
	}
	return requested
}

// resolveRegion determines the final region to use after SDK config loading.
//
// The sdkRegion parameter is the region after SDK loading, which already
// incorporates explicit cfgRegion (if set) or env/profile resolution.
//
// Priority (already applied by SDK before this function):
//  1. Explicit cfgRegion (passed to SDK via config.WithRegion)
//  2. Environment variables (AWS_REGION, AWS_DEFAULT_REGION)
//  3. Shared config/credentials profile
//
// This function only applies the fallback default:
//   - If sdkRegion is still empty AND no custom endpoint, default to us-east-1
//   - For S3-compatible stores (endpoint set), no defaulting occurs
func resolveRegion(cfgRegion, endpoint, sdkRegion string) string {
	// SDK already resolved region (from explicit config, env, or profile)
	if sdkRegion != "" {
		return sdkRegion
	}

	// Only default for AWS S3 (no custom endpoint)
	if endpoint == "" {
		return DefaultAWSRegion
	}

	// S3-compatible: no default, provider may not need region
	return ""
}

func s3MeasuredSize(ptr *int64) (int64, bool) {
	if ptr == nil || *ptr < 0 {
		return 0, false
	}
	return *ptr, true
}

func isS3DirectoryBucket(bucket string) bool {
	b := strings.ToLower(strings.TrimSpace(bucket))
	return strings.HasSuffix(b, "--x-s3") || strings.HasSuffix(b, "--table-s3")
}

func (p *Provider) s3ObjectETagEvidence(cleanedETag string, sse types.ServerSideEncryption, kmsKeyID, sseCustAlgo *string) (digest string, disqualified bool) {
	if isS3DirectoryBucket(p.bucket) {
		return "", true
	}
	if sse != "" && sse != types.ServerSideEncryptionAes256 {
		return "", true
	}
	if aws.ToString(kmsKeyID) != "" || aws.ToString(sseCustAlgo) != "" {
		return "", true
	}
	if !provider.IsS3SinglePartHex32ETag(cleanedETag) {
		return "", false
	}
	if p.customEndpoint {
		// Custom S3-compatible endpoints require explicit operator endpoint/dataset
		// qualification rather than adapter-level AWS S3 digest proof.
		return "", false
	}
	return provider.ETagDigestS3MD5, false
}
