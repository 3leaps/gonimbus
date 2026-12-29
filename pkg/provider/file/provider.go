package file

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// Provider implements provider.Provider for local filesystem paths.
//
// Keys are treated as relative paths under BaseDir.
//
// This provider is intended for bucket-to-local transfer workflows.
type Provider struct {
	baseDir               string
	realBaseDir           string
	metadataSidecarSuffix string
	symlinkPolicy         string
}

// Ensure Provider implements provider capability interfaces.
var (
	_ provider.Provider            = (*Provider)(nil)
	_ provider.ObjectGetter        = (*Provider)(nil)
	_ provider.VersionedGetter     = (*Provider)(nil)
	_ provider.ObjectRanger        = (*Provider)(nil)
	_ provider.ObjectPutter        = (*Provider)(nil)
	_ provider.ConditionalPutter   = (*Provider)(nil)
	_ provider.MetadataAwarePutter = (*Provider)(nil)
	_ provider.ObjectDeleter       = (*Provider)(nil)
	_ provider.RevisionGetter      = (*Provider)(nil)
)

type Config struct {
	BaseDir               string
	MetadataSidecarSuffix string
	SymlinkPolicy         string
}

const (
	DefaultMetadataSidecarSuffix = ".gnb-meta.json"
	metadataSidecarSchema        = "gonimbus.reflow.meta.v1"
	SymlinkPolicySkip            = "skip"
	SymlinkPolicyFollow          = "follow"

	// ifAbsentTempCreatePattern is the CreateTemp pattern for IfAbsent staging.
	// List excludes only basenames matching isReservedIfAbsentTempName — not
	// ordinary keys that merely contain the token "gonimbus-ifabsent".
	ifAbsentTempCreatePattern = "gonimbus-ifabsent-*.tmp"
	ifAbsentTempNamePrefix    = "gonimbus-ifabsent-"
	ifAbsentTempNameSuffix    = ".tmp"
)

type metadataSidecar struct {
	Schema       string            `json:"schema"`
	UserMetadata map[string]string `json:"user_metadata,omitempty"`
	ContentType  string            `json:"content_type,omitempty"`
	StorageClass string            `json:"storage_class,omitempty"`
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.BaseDir) == "" {
		return fmt.Errorf("base dir is required")
	}
	if strings.Contains(strings.TrimSpace(c.MetadataSidecarSuffix), "/") {
		return fmt.Errorf("metadata sidecar suffix must not contain '/'")
	}
	switch strings.TrimSpace(c.SymlinkPolicy) {
	case "", SymlinkPolicySkip, SymlinkPolicyFollow:
	default:
		return fmt.Errorf("symlink policy must be one of: skip, follow")
	}
	return nil
}

func New(cfg Config) (*Provider, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	base := filepath.Clean(cfg.BaseDir)
	realBase := base
	if resolved, err := filepath.EvalSymlinks(base); err == nil {
		realBase = filepath.Clean(resolved)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	suffix := strings.TrimSpace(cfg.MetadataSidecarSuffix)
	if suffix == "" {
		suffix = DefaultMetadataSidecarSuffix
	}
	symlinkPolicy := strings.TrimSpace(cfg.SymlinkPolicy)
	if symlinkPolicy == "" {
		symlinkPolicy = SymlinkPolicySkip
	}
	return &Provider{baseDir: base, realBaseDir: realBase, metadataSidecarSuffix: suffix, symlinkPolicy: symlinkPolicy}, nil
}

func (p *Provider) Close() error { return nil }

func (p *Provider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	_ = ctx
	maxKeys := opts.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}

	prefix := strings.TrimPrefix(opts.Prefix, "/")
	keys, err := p.collectKeys(prefix)
	if err != nil {
		return nil, p.wrapError("List", opts.Prefix, err)
	}
	sort.Strings(keys)

	start := 0
	if opts.ContinuationToken != "" {
		// Start strictly after the last returned key.
		idx := sort.SearchStrings(keys, opts.ContinuationToken)
		for idx < len(keys) && keys[idx] <= opts.ContinuationToken {
			idx++
		}
		start = idx
	}

	end := start + maxKeys
	if end > len(keys) {
		end = len(keys)
	}

	objects := make([]provider.ObjectSummary, 0, end-start)
	for _, k := range keys[start:end] {
		full, err := p.pathUnderRoot(p.realBaseDir, k)
		if err != nil {
			continue
		}
		st, err := os.Stat(full)
		if err != nil || st.IsDir() {
			continue
		}
		revision := fileVersionToken(st)
		objects = append(objects, provider.ObjectSummary{
			Key: k, Size: st.Size(), SizeKnown: st.Size() >= 0, ETag: revision, Revision: revision, LastModified: st.ModTime(),
		})
	}

	res := &provider.ListResult{Objects: objects}
	if end < len(keys) {
		res.IsTruncated = true
		res.ContinuationToken = keys[end-1]
	}
	return res, nil
}

func (p *Provider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	_ = ctx
	_, st, err := p.statReadPath(key)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderFile, Key: key, Err: provider.ErrNotFound}
		}
		return nil, p.wrapError("Head", key, err)
	}
	if !st.Mode().IsRegular() {
		return nil, &provider.ProviderError{Op: "Head", Provider: provider.ProviderFile, Key: key, Err: provider.ErrNotFound}
	}

	out := &provider.ObjectMeta{
		ObjectSummary:          provider.ObjectSummary{Key: strings.TrimPrefix(key, "/"), Size: st.Size(), SizeKnown: st.Size() >= 0, ETag: fileVersionToken(st), LastModified: st.ModTime()},
		ContentType:            "",
		Metadata:               nil,
		ETagDigestDisqualified: true,
	}
	sidecar, err := p.readMetadataSidecar(key)
	if err != nil {
		return nil, p.wrapError("Head", key, err)
	}
	if sidecar != nil {
		out.ContentType = sidecar.ContentType
		out.Metadata = sidecar.UserMetadata
		out.StorageClass = sidecar.StorageClass
	}
	return out, nil
}

func (p *Provider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	_ = ctx
	f, st, err := p.openReadPath(key)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, &provider.ProviderError{Op: "GetObject", Provider: provider.ProviderFile, Key: key, Err: provider.ErrNotFound}
		}
		return nil, 0, p.wrapError("GetObject", key, err)
	}
	return f, st.Size(), nil
}

func (p *Provider) GetObjectVersioned(ctx context.Context, key string) (io.ReadCloser, provider.ObjectMeta, error) {
	_ = ctx
	f, st, err := p.openReadPath(key)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, provider.ObjectMeta{}, &provider.ProviderError{Op: "GetObjectVersioned", Provider: provider.ProviderFile, Key: key, Err: provider.ErrNotFound}
		}
		return nil, provider.ObjectMeta{}, p.wrapError("GetObjectVersioned", key, err)
	}
	meta := provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:          strings.TrimPrefix(key, "/"),
			Size:         st.Size(),
			SizeKnown:    st.Size() >= 0,
			ETag:         fileVersionToken(st),
			LastModified: st.ModTime(),
		},
		ETagDigestDisqualified: true,
	}
	sidecar, err := p.readMetadataSidecar(key)
	if err != nil {
		_ = f.Close()
		return nil, provider.ObjectMeta{}, p.wrapError("GetObjectVersioned", key, err)
	}
	if sidecar != nil {
		meta.ContentType = sidecar.ContentType
		meta.Metadata = sidecar.UserMetadata
		meta.StorageClass = sidecar.StorageClass
	}
	return f, meta, nil
}

// GetObjectRevision opens the file and refuses if its admitted local revision
// token no longer matches the opened file.
func (p *Provider) GetObjectRevision(ctx context.Context, key string, revision provider.SourceRevision) (io.ReadCloser, provider.ObjectMeta, error) {
	_ = ctx
	if err := revision.Validate(); err != nil {
		return nil, provider.ObjectMeta{}, err
	}
	if revision.Kind != provider.RevisionETag && revision.Kind != provider.RevisionNative {
		return nil, provider.ObjectMeta{}, provider.ErrReplayUnverifiable
	}
	f, st, err := p.openReadPath(key)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, provider.ObjectMeta{}, &provider.ProviderError{Op: "GetObjectRevision", Provider: provider.ProviderFile, Key: key, Err: provider.ErrNotFound}
		}
		return nil, provider.ObjectMeta{}, p.wrapError("GetObjectRevision", key, err)
	}
	token := fileVersionToken(st)
	if token != strings.Trim(strings.TrimSpace(revision.Value), "\"") {
		_ = f.Close()
		return nil, provider.ObjectMeta{}, &provider.ProviderError{Op: "GetObjectRevision", Provider: provider.ProviderFile, Key: key, Err: provider.ErrSourceChanged}
	}
	meta := provider.ObjectMeta{
		ObjectSummary: provider.ObjectSummary{
			Key:          strings.TrimPrefix(key, "/"),
			Size:         st.Size(),
			SizeKnown:    st.Size() >= 0,
			ETag:         token,
			Revision:     token,
			LastModified: st.ModTime(),
		},
		ETagDigestDisqualified: true,
	}
	return f, meta, nil
}

func (p *Provider) GetRange(ctx context.Context, key string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	_ = ctx
	f, st, err := p.openReadPath(key)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, &provider.ProviderError{Op: "GetRange", Provider: provider.ProviderFile, Key: key, Err: provider.ErrNotFound}
		}
		return nil, 0, p.wrapError("GetRange", key, err)
	}

	if start < 0 {
		_ = f.Close()
		return nil, 0, p.wrapError("GetRange", key, fmt.Errorf("start must be >= 0"))
	}
	if endInclusive < start {
		_ = f.Close()
		return nil, 0, p.wrapError("GetRange", key, fmt.Errorf("end must be >= start"))
	}
	length := (endInclusive - start) + 1
	if start >= st.Size() {
		_ = f.Close()
		return io.NopCloser(strings.NewReader("")), 0, nil
	}
	if start+length > st.Size() {
		length = st.Size() - start
	}

	// Wrap with a closer that closes the file.
	r := io.NewSectionReader(f, start, length)
	return &sectionReadCloser{r: r, c: f}, length, nil
}

type sectionReadCloser struct {
	r io.Reader
	c io.Closer
}

func (s *sectionReadCloser) Read(p []byte) (int, error) { return s.r.Read(p) }
func (s *sectionReadCloser) Close() error               { return s.c.Close() }

func (p *Provider) PutObject(ctx context.Context, key string, body io.Reader, contentLength int64) error {
	_ = ctx
	_ = contentLength
	full, err := p.fullPath(key)
	if err != nil {
		return p.wrapError("PutObject", key, err)
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return p.wrapError("PutObject", key, err)
	}

	tmp, err := os.CreateTemp(filepath.Dir(full), "gonimbus-put-*")
	if err != nil {
		return p.wrapError("PutObject", key, err)
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()

	if _, err := io.Copy(tmp, body); err != nil {
		return p.wrapError("PutObject", key, err)
	}
	if err := tmp.Close(); err != nil {
		return p.wrapError("PutObject", key, err)
	}

	if err := os.Rename(tmpName, full); err != nil {
		return p.wrapError("PutObject", key, err)
	}
	if err := p.removeMetadataSidecar(key); err != nil {
		return p.wrapError("PutObject", key, err)
	}
	return nil
}

func (p *Provider) PutObjectWithOptions(ctx context.Context, key string, body io.Reader, contentLength int64, opts provider.PutOptions) error {
	if err := p.PutObject(ctx, key, body, contentLength); err != nil {
		return err
	}
	if opts.Empty() {
		return nil
	}
	if err := p.writeMetadataSidecar(key, opts); err != nil {
		return p.wrapError("PutObject", key, err)
	}
	return nil
}

func (p *Provider) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition) (provider.PutResult, error) {
	_ = ctx
	_ = contentLength
	if err := precond.Validate(); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}

	full, err := p.fullPath(key)
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil { // #nosec G301 -- match existing file-provider PutObject directory mode for local destination compatibility.
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}

	if precond.IfMatchETag != nil {
		return p.putObjectIfMatch(ctx, key, full, body, *precond.IfMatchETag)
	}

	// IfAbsent: write a complete same-dir temp, then no-replace publish (Link).
	// Never stream to the final path under O_EXCL/CREATE_NEW — a hard interrupt
	// mid-stream would leave a visible partial final (D1 truncated-dest class).
	return p.putObjectIfAbsent(ctx, key, full, body)
}

func (p *Provider) PutObjectConditionalWithOptions(ctx context.Context, key string, body io.Reader, contentLength int64, precond provider.PutPrecondition, opts provider.PutOptions) (provider.PutResult, error) {
	result, err := p.PutObjectConditional(ctx, key, body, contentLength, precond)
	if err != nil {
		return provider.PutResult{}, err
	}
	if opts.Empty() {
		return result, nil
	}
	if err := p.writeMetadataSidecar(key, opts); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	return result, nil
}

// Compile-time assertions that the declared If-Match capability is backed by a
// callable ConditionalPutter (the file adapter has no multipart path).
var (
	_ provider.ConditionalCapabilityReporter = (*Provider)(nil)
	_ provider.ConditionalPutter             = (*Provider)(nil)
)

// ConditionalWriteCapabilities declares the conditional-write predicates this
// file adapter honors: IfAbsent (same-dir temp + no-replace Link publish) and
// IfMatch (lock + ETag compare-and-swap). The file provider has no multipart
// path, so conditional multipart completion is not offered.
func (p *Provider) ConditionalWriteCapabilities() provider.ConditionalWriteCapabilities {
	return provider.ConditionalWriteCapabilities{
		IfAbsent:                       true,
		IfMatchETag:                    true,
		ConditionalMultipartCompletion: false,
	}
}

// putObjectIfAbsent stages the full body in a reserved same-directory temp,
// then publishes with os.Link (atomic no-replace). Plain rename is forbidden:
// it replaces an existing final and would violate IfAbsent.
func (p *Provider) putObjectIfAbsent(ctx context.Context, key, full string, body io.Reader) (provider.PutResult, error) {
	_ = ctx
	dir := filepath.Dir(full)
	tmp, err := os.CreateTemp(dir, ifAbsentTempCreatePattern) // #nosec G304 -- dir is filepath.Dir of fullPath under configured baseDir.
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if _, err := io.Copy(tmp, body); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if err := tmp.Close(); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}

	// No-replace publish: Link fails if final already exists; never use os.Rename.
	if err := os.Link(tmpName, full); err != nil {
		if isAlreadyExistsLinkError(err) {
			return provider.PutResult{}, p.wrapError("PutObjectConditional", key, os.ErrExist)
		}
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	// Final is durable. Staging path is a second hard link — best-effort remove.
	// If immediate unlink fails, leave cleanup=true so defer retries removal.
	if err := os.Remove(tmpName); err == nil {
		cleanup = false
	}

	token, err := p.statVersion(full)
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if err := p.removeMetadataSidecar(key); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	return provider.PutResult{ETag: token}, nil
}

func isAlreadyExistsLinkError(err error) bool {
	if err == nil {
		return false
	}
	if os.IsExist(err) || errors.Is(err, os.ErrExist) {
		return true
	}
	// Some platforms surface EEXIST without os.IsExist matching; message fallback
	// is intentionally narrow.
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "file exists") || strings.Contains(msg, "already exists")
}

// isReservedIfAbsentTempName reports whether a provider-relative key is a
// CreateTemp staging name for IfAbsent. Match is basename-only and exact shape
// gonimbus-ifabsent-<nonempty>.tmp so ordinary object keys are never hidden.
func isReservedIfAbsentTempName(rel string) bool {
	base := filepath.Base(filepath.ToSlash(rel))
	if !strings.HasPrefix(base, ifAbsentTempNamePrefix) || !strings.HasSuffix(base, ifAbsentTempNameSuffix) {
		return false
	}
	mid := base[len(ifAbsentTempNamePrefix) : len(base)-len(ifAbsentTempNameSuffix)]
	if mid == "" {
		return false
	}
	// CreateTemp random segment has no path separators or extra dots in practice;
	// reject separators defensively. Allow alphanumerics and common CreateTemp chars.
	for _, r := range mid {
		if r == '/' || r == '\\' || r == '.' {
			return false
		}
	}
	return true
}

func (p *Provider) putObjectIfMatch(ctx context.Context, key, full string, body io.Reader, etag string) (provider.PutResult, error) {
	lockPath := full + ".gonimbus.lock"
	lock, err := acquireFileLock(ctx, lockPath)
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	defer func() {
		_ = lock.Close()
		_ = os.Remove(lockPath)
	}()

	current, err := p.statVersion(full)
	if err != nil {
		if os.IsNotExist(err) {
			return provider.PutResult{}, &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderFile, Key: key, Err: provider.ErrPreconditionFailed}
		}
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if current != etag {
		return provider.PutResult{}, &provider.ProviderError{Op: "PutObjectConditional", Provider: provider.ProviderFile, Key: key, Err: provider.ErrPreconditionFailed}
	}

	tmp, err := os.CreateTemp(filepath.Dir(full), "gonimbus-cas-*")
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := io.Copy(tmp, body); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if err := tmp.Close(); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if err := os.Rename(tmpName, full); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	cleanup = false
	token, err := p.statVersion(full)
	if err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	if err := p.removeMetadataSidecar(key); err != nil {
		return provider.PutResult{}, p.wrapError("PutObjectConditional", key, err)
	}
	return provider.PutResult{ETag: token}, nil
}

func acquireFileLock(ctx context.Context, lockPath string) (*os.File, error) {
	for {
		f, err := os.OpenFile(lockPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- lockPath is derived from fullPath under configured provider baseDir.
		if err == nil {
			return f, nil
		}
		if !os.IsExist(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (p *Provider) statVersion(full string) (string, error) {
	st, err := os.Stat(full)
	if err != nil {
		return "", err
	}
	return fileVersionToken(st), nil
}

func fileVersionToken(st os.FileInfo) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "size=%d;mtime=%d;mode=%s", st.Size(), st.ModTime().UnixNano(), st.Mode().String())
	return hex.EncodeToString(h.Sum(nil))
}

func (p *Provider) DeleteObject(ctx context.Context, key string) error {
	_ = ctx
	full, err := p.fullPath(key)
	if err != nil {
		return p.wrapError("DeleteObject", key, err)
	}
	if err := os.Remove(full); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return p.wrapError("DeleteObject", key, err)
	}
	if err := p.removeMetadataSidecar(key); err != nil {
		return p.wrapError("DeleteObject", key, err)
	}
	return nil
}

func (p *Provider) readMetadataSidecar(key string) (*metadataSidecar, error) {
	sidecarKey := key + p.metadataSidecarSuffix
	f, _, err := p.openReadPath(sidecarKey)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	var sidecar metadataSidecar
	if err := json.Unmarshal(raw, &sidecar); err != nil {
		return nil, err
	}
	if sidecar.Schema != metadataSidecarSchema {
		return nil, fmt.Errorf("metadata sidecar schema mismatch")
	}
	return &sidecar, nil
}

func (p *Provider) writeMetadataSidecar(key string, opts provider.PutOptions) error {
	full, err := p.metadataSidecarPath(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	sidecar := metadataSidecar{
		Schema:       metadataSidecarSchema,
		UserMetadata: cloneStringMap(opts.UserMetadata),
		ContentType:  opts.ContentType,
		StorageClass: opts.StorageClass,
	}
	tmp, err := os.CreateTemp(filepath.Dir(full), "gonimbus-meta-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(sidecar); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, full); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (p *Provider) removeMetadataSidecar(key string) error {
	full, err := p.metadataSidecarPath(key)
	if err != nil {
		return err
	}
	if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (p *Provider) metadataSidecarPath(key string) (string, error) {
	return p.fullPath(key + p.metadataSidecarSuffix)
}

func (p *Provider) fullPath(key string) (string, error) {
	return p.pathUnderRoot(p.baseDir, key)
}

func (p *Provider) readPath(key string) (string, error) {
	lexicalFull, err := p.pathUnderRoot(p.baseDir, key)
	if err != nil {
		return "", err
	}
	switch p.symlinkPolicy {
	case SymlinkPolicyFollow:
		resolved, err := filepath.EvalSymlinks(lexicalFull)
		if err != nil {
			return "", err
		}
		resolved = filepath.Clean(resolved)
		if !pathWithinRoot(p.realBaseDir, resolved) {
			return "", fmt.Errorf("file source path escapes base dir")
		}
		return resolved, nil
	default:
		hasSymlink, err := pathContainsSymlink(lexicalFull)
		if err != nil {
			return "", err
		}
		if hasSymlink {
			return "", fmt.Errorf("file source path uses a symlink")
		}
		return lexicalFull, nil
	}
}

func (p *Provider) statReadPath(key string) (string, os.FileInfo, error) {
	full, err := p.readPath(key)
	if err != nil {
		return "", nil, err
	}
	st, err := os.Stat(full)
	if err != nil {
		return "", nil, err
	}
	if !st.Mode().IsRegular() {
		return "", nil, fmt.Errorf("file source path is not a regular file")
	}
	return full, st, nil
}

func (p *Provider) openReadPath(key string) (*os.File, os.FileInfo, error) {
	full, err := p.readPath(key)
	if err != nil {
		return nil, nil, err
	}
	f, err := openReadNoFollow(full)
	if err != nil {
		return nil, nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("file source path is not a regular file")
	}
	return f, st, nil
}

func (p *Provider) pathUnderRoot(root string, key string) (string, error) {
	key = strings.TrimSpace(key)
	key = strings.TrimPrefix(key, "/")
	// Prevent path traversal.
	clean := filepath.Clean("/" + key)
	clean = strings.TrimPrefix(clean, "/")
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("invalid key path")
	}
	return filepath.Join(root, filepath.FromSlash(clean)), nil
}

func pathWithinRoot(root string, path string) bool {
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(path))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func pathContainsSymlink(path string) (bool, error) {
	cleanPath := filepath.Clean(path)
	volume := filepath.VolumeName(cleanPath)
	rest := strings.TrimPrefix(cleanPath, volume)
	if filepath.IsAbs(cleanPath) {
		rest = strings.TrimPrefix(rest, string(filepath.Separator))
	}
	parts := strings.Split(rest, string(filepath.Separator))

	cur := volume
	if filepath.IsAbs(cleanPath) {
		cur += string(filepath.Separator)
	}
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if cur == "" || cur == string(filepath.Separator) || strings.HasSuffix(cur, string(filepath.Separator)) {
			cur += part
		} else {
			cur = filepath.Join(cur, part)
		}
		info, err := os.Lstat(cur)
		if err != nil {
			return false, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			if isDarwinSystemPathAlias(cur) {
				continue
			}
			return true, nil
		}
	}
	return false, nil
}

func isDarwinSystemPathAlias(path string) bool {
	if runtime.GOOS != "darwin" {
		return false
	}
	clean := filepath.Clean(path)
	sep := string(filepath.Separator)
	var expected string
	switch clean {
	case sep + "etc":
		expected = filepath.Clean(sep + filepath.Join("private", "etc"))
	case sep + "tmp":
		expected = filepath.Clean(sep + filepath.Join("private", "tmp"))
	case sep + "var":
		expected = filepath.Clean(sep + filepath.Join("private", "var"))
	default:
		return false
	}
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return false
	}
	return filepath.Clean(resolved) == expected
}

func (p *Provider) collectKeys(prefix string) ([]string, error) {
	root, err := p.pathUnderRoot(p.realBaseDir, prefix)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(root); err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, err
	}

	var keys []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(p.realBaseDir, path)
		if err != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if p.metadataSidecarSuffix != "" && strings.HasSuffix(rel, p.metadataSidecarSuffix) {
			return nil
		}
		if isReservedIfAbsentTempName(rel) {
			return nil
		}
		keys = append(keys, rel)
		return nil
	})
	return keys, nil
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

func (p *Provider) wrapError(op, key string, err error) error {
	wrapped := &provider.ProviderError{Op: op, Provider: provider.ProviderFile, Key: key, Err: err}
	if err == nil {
		wrapped.Err = fmt.Errorf("unknown error")
	}
	// Normalize common filesystem errors to provider sentinels.
	if os.IsNotExist(err) {
		wrapped.Err = provider.ErrNotFound
	}
	if os.IsExist(err) {
		wrapped.Err = provider.ErrAlreadyExists
	}
	if os.IsPermission(err) {
		wrapped.Err = provider.ErrAccessDenied
	}
	return wrapped
}

// File providers don't use ETag; provide a consistent "modified" time for records.
