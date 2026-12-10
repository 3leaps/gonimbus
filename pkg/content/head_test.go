package content

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/provider"
)

type fakeProvider struct {
	meta provider.ObjectMeta
	data []byte
}

func (p *fakeProvider) List(ctx context.Context, opts provider.ListOptions) (*provider.ListResult, error) {
	return nil, nil
}

func (p *fakeProvider) Head(ctx context.Context, key string) (*provider.ObjectMeta, error) {
	m := p.meta
	m.Key = key
	return &m, nil
}

func (p *fakeProvider) Close() error { return nil }

func (p *fakeProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	return io.NopCloser(bytes.NewReader(p.data)), int64(len(p.data)), nil
}

func TestHeadBytes_FallbackGetObject(t *testing.T) {
	p := &fakeProvider{meta: provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: 11, LastModified: time.Now()}}, data: []byte("hello world")}
	b, meta, err := HeadBytes(context.Background(), p, "k", 5)
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.Equal(t, []byte("hello"), b)
}

type partialHeadReader struct{}

func (partialHeadReader) Read(p []byte) (int, error) {
	return copy(p, []byte("partial")), errors.New("synthetic read failure")
}

type partialHeadProvider struct {
	*fakeProvider
	requests int
}

func (p *partialHeadProvider) GetObject(context.Context, string) (io.ReadCloser, int64, error) {
	p.requests++
	return io.NopCloser(partialHeadReader{}), 100, nil
}

func TestHeadBytesWithPartialPreservesLegacyErrorBehavior(t *testing.T) {
	p := &partialHeadProvider{fakeProvider: &fakeProvider{meta: provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: 100}}}}
	b, meta, err := HeadBytesWithPartial(context.Background(), p, "key", 20)
	require.Error(t, err)
	require.NotNil(t, meta)
	require.Equal(t, []byte("partial"), b)
	require.Equal(t, 1, p.requests)
	b, meta, err = HeadBytes(context.Background(), p, "key", 20)
	require.Error(t, err)
	require.NotNil(t, meta)
	require.Nil(t, b)
	require.Equal(t, 2, p.requests, "each call makes exactly one source read")
}

type strictRangeAndGetProvider struct {
	meta           provider.ObjectMeta
	data           []byte
	rangeCalls     int
	getObjectCalls int
}

func (p *strictRangeAndGetProvider) List(context.Context, provider.ListOptions) (*provider.ListResult, error) {
	return nil, nil
}

func (p *strictRangeAndGetProvider) Head(_ context.Context, key string) (*provider.ObjectMeta, error) {
	m := p.meta
	m.Key = key
	return &m, nil
}

func (p *strictRangeAndGetProvider) Close() error { return nil }

func (p *strictRangeAndGetProvider) GetRange(_ context.Context, _ string, start, endInclusive int64) (io.ReadCloser, int64, error) {
	p.rangeCalls++
	if len(p.data) == 0 || start < 0 || start >= int64(len(p.data)) {
		return nil, 0, errors.New("InvalidRange: The requested range is not satisfiable")
	}
	if endInclusive >= int64(len(p.data)) {
		endInclusive = int64(len(p.data)) - 1
	}
	b := p.data[start : endInclusive+1]
	return io.NopCloser(bytes.NewReader(b)), int64(len(b)), nil
}

func (p *strictRangeAndGetProvider) GetObject(_ context.Context, _ string) (io.ReadCloser, int64, error) {
	p.getObjectCalls++
	return io.NopCloser(bytes.NewReader(p.data)), int64(len(p.data)), nil
}

func TestHeadBytesWithPartial_ZeroByteAndAbsentLength(t *testing.T) {
	t.Run("zero_byte_object_uses_unranged_get_and_no_range_call", func(t *testing.T) {
		p := &strictRangeAndGetProvider{
			meta: provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: 0, LastModified: time.Now()}},
			data: nil,
		}
		b, meta, err := HeadBytesWithPartial(context.Background(), p, "empty.dat", 4096)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Empty(t, b)
		require.Equal(t, 0, p.rangeCalls, "zero-byte object must not issue GetRange")
		require.Equal(t, 1, p.getObjectCalls, "zero-byte object uses one unranged GetObject")
	})

	t.Run("absent_length_non_empty_object_reads_bounded_bytes", func(t *testing.T) {
		p := &strictRangeAndGetProvider{
			// Head omitted Content-Length (mapped to 0 by S3 provider), but body is non-empty.
			meta: provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: 0, LastModified: time.Now()}},
			data: []byte("hello world"),
		}
		b, meta, err := HeadBytesWithPartial(context.Background(), p, "unknown-len.dat", 5)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, []byte("hello"), b)
		require.Equal(t, 0, p.rangeCalls)
		require.Equal(t, 1, p.getObjectCalls)
	})

	t.Run("one_byte_object_uses_range_read", func(t *testing.T) {
		p := &strictRangeAndGetProvider{
			meta: provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: 1, LastModified: time.Now()}},
			data: []byte("x"),
		}
		b, meta, err := HeadBytesWithPartial(context.Background(), p, "one.dat", 4096)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, []byte("x"), b)
		require.Equal(t, 1, p.rangeCalls)
		require.Equal(t, 0, p.getObjectCalls)
	})

	t.Run("large_object_uses_bounded_range_read", func(t *testing.T) {
		data := bytes.Repeat([]byte("a"), 1024)
		p := &strictRangeAndGetProvider{
			meta: provider.ObjectMeta{ObjectSummary: provider.ObjectSummary{Size: int64(len(data)), LastModified: time.Now()}},
			data: data,
		}
		b, meta, err := HeadBytesWithPartial(context.Background(), p, "large.dat", 64)
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, data[:64], b)
		require.Equal(t, 1, p.rangeCalls)
		require.Equal(t, 0, p.getObjectCalls)
	})
}
