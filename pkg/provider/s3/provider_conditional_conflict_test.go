package s3

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/preflight"
	"github.com/3leaps/gonimbus/pkg/provider"
)

type stubHTTPStatusError struct {
	code int
	msg  string
}

func (e stubHTTPStatusError) Error() string       { return e.msg }
func (e stubHTTPStatusError) HTTPStatusCode() int { return e.code }

type stubAPIWithHTTPStatusError struct {
	*smithy.GenericAPIError
	statusCode int
}

func (e stubAPIWithHTTPStatusError) HTTPStatusCode() int { return e.statusCode }

func TestWrapConditionalPutError_StructuredClassificationOnly(t *testing.T) {
	p := &Provider{bucket: "test-bucket"}

	t.Run("ConditionalRequestConflict API error code maps to ErrConditionalRequestConflict", func(t *testing.T) {
		apiErr := &smithy.GenericAPIError{
			Code:    "ConditionalRequestConflict",
			Message: "A conflicting operation occurred",
		}
		err := p.wrapConditionalPutError("data/key", provider.PutPrecondition{IfAbsent: true}, apiErr)
		require.True(t, provider.IsConditionalRequestConflict(err))
		require.False(t, provider.IsAlreadyExists(err))
		require.False(t, provider.IsPreconditionFailed(err))
	})

	t.Run("HTTP 409 status response without API code maps to ErrConditionalRequestConflict", func(t *testing.T) {
		http409 := stubHTTPStatusError{code: http.StatusConflict, msg: "conflict"}
		err := p.wrapConditionalPutError("data/key", provider.PutPrecondition{IfAbsent: true}, http409)
		require.True(t, provider.IsConditionalRequestConflict(err))
		require.False(t, provider.IsAlreadyExists(err))
		require.False(t, provider.IsPreconditionFailed(err))
	})

	t.Run("unstructured text mentioning 409, ConditionalRequestConflict, or PreconditionFailed never upgrades", func(t *testing.T) {
		text409 := errors.New("operation error S3: PutObject, https response error StatusCode: 409, RequestID: req-1")
		err409 := p.wrapConditionalPutError("data/key", provider.PutPrecondition{IfAbsent: true}, text409)
		require.False(t, provider.IsConditionalRequestConflict(err409))
		require.False(t, provider.IsAlreadyExists(err409))

		textConflict := errors.New("Put \"https://example.invalid/test-bucket/ConditionalRequestConflict/key\": dial tcp: timeout")
		errConflict := p.wrapConditionalPutError("ConditionalRequestConflict/key", provider.PutPrecondition{IfAbsent: true}, textConflict)
		require.False(t, provider.IsConditionalRequestConflict(errConflict))
		require.False(t, provider.IsAlreadyExists(errConflict))

		text412 := errors.New("Put \"https://example.invalid/test-bucket/PreconditionFailed/.gonimbus-preflight/probe\": dial tcp: status code: 412")
		err412 := p.wrapConditionalPutError("PreconditionFailed/key", provider.PutPrecondition{IfAbsent: true}, text412)
		require.False(t, provider.IsAlreadyExists(err412))
		require.False(t, provider.IsPreconditionFailed(err412))
	})

	t.Run("HTTP 412 with unrecognized explicit API error code stays conservative", func(t *testing.T) {
		err412Other := stubAPIWithHTTPStatusError{
			GenericAPIError: &smithy.GenericAPIError{
				Code:    "UnrecognizedCustomCode",
				Message: "unexpected 412 response with non-precondition API error code",
			},
			statusCode: http.StatusPreconditionFailed,
		}
		err := p.wrapConditionalPutError("data/key", provider.PutPrecondition{IfAbsent: true}, err412Other)
		require.False(t, provider.IsAlreadyExists(err), "explicit unrecognized API error code must not upgrade to ErrAlreadyExists on HTTP 412")
		require.False(t, provider.IsPreconditionFailed(err), "explicit unrecognized API error code must not upgrade to ErrPreconditionFailed on HTTP 412")
	})

	t.Run("412 PreconditionFailed API error maps to ErrAlreadyExists for IfAbsent", func(t *testing.T) {
		apiErr := &smithy.GenericAPIError{
			Code:    "PreconditionFailed",
			Message: "At least one of the pre-conditions you specified did not hold",
		}
		err := p.wrapConditionalPutError("data/key", provider.PutPrecondition{IfAbsent: true}, apiErr)
		require.True(t, provider.IsAlreadyExists(err))
		require.False(t, provider.IsConditionalRequestConflict(err))
	})

	t.Run("HTTP 412 status response without API code maps to ErrAlreadyExists for IfAbsent", func(t *testing.T) {
		http412 := stubHTTPStatusError{code: http.StatusPreconditionFailed, msg: "precondition failed"}
		err := p.wrapConditionalPutError("data/key", provider.PutPrecondition{IfAbsent: true}, http412)
		require.True(t, provider.IsAlreadyExists(err))
		require.False(t, provider.IsConditionalRequestConflict(err))
	})
}

func newWireTestS3Provider(t *testing.T, endpoint string) *Provider {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	p, err := New(context.Background(), Config{
		Bucket:         "test-bucket",
		Region:         "us-east-1",
		Endpoint:       endpoint,
		ForcePathStyle: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestS3ProviderConditionalErrors_RealTransportNeverUpgradesFromText(t *testing.T) {
	ctx := context.Background()

	t.Run("prefix containing PreconditionFailed plus transport failure never yields honored", func(t *testing.T) {
		var putCount atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				n := putCount.Add(1)
				if n == 1 {
					w.Header().Set("ETag", `"etag-1"`)
					w.WriteHeader(http.StatusOK)
					return
				}
				// Force a real transport failure on the second probe PUT so the SDK
				// wraps the request URL (which contains "PreconditionFailed").
				if hj, ok := w.(http.Hijacker); ok {
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
						return
					}
				}
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		}))
		defer server.Close()

		p := newWireTestS3Provider(t, server.URL)

		res := preflight.ProbeIfAbsentSemantics(ctx, p, preflight.Spec{
			Mode:        preflight.ModeWriteProbe,
			ProbePrefix: "PreconditionFailed/.gonimbus-preflight/",
		})
		require.GreaterOrEqual(t, putCount.Load(), int32(2), "expected both probe PUTs to hit transport")
		require.NotEqual(t, preflight.IfAbsentProbeHonored, res.Status, "transport error on prefix containing PreconditionFailed must never upgrade to honored")
		require.Equal(t, preflight.IfAbsentProbeInconclusive, res.Status)
	})

	t.Run("HTTP 403 AccessDenied with StatusCode 409 or PreconditionFailed in message never upgrades", func(t *testing.T) {
		var hits atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>denied; upstream reported StatusCode: 409 ConditionalRequestConflict and PreconditionFailed status code: 412</Message></Error>`))
		}))
		defer server.Close()

		p := newWireTestS3Provider(t, server.URL)

		_, err := p.PutObjectConditional(ctx, "data/key.txt", bytes.NewReader([]byte("x")), 1, provider.PutPrecondition{IfAbsent: true})
		require.Equal(t, int32(1), hits.Load(), "expected wire HTTP request")
		require.Error(t, err)
		require.True(t, provider.IsAccessDenied(err), "expected AccessDenied, got %v", err)
		require.False(t, provider.IsConditionalRequestConflict(err), "403 must never upgrade to ErrConditionalRequestConflict from message text")
		require.False(t, provider.IsAlreadyExists(err), "403 must never upgrade to ErrAlreadyExists from message text")
		require.False(t, provider.IsPreconditionFailed(err), "403 must never upgrade to ErrPreconditionFailed from message text")
	})

	t.Run("HTTP 409 ConditionalRequestConflict and HTTP 412 PreconditionFailed classify accurately over wire", func(t *testing.T) {
		var hits atomic.Int32
		var status atomic.Int32
		var body atomic.Value
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(int(status.Load()))
			_, _ = w.Write([]byte(body.Load().(string)))
		}))
		defer server.Close()

		p := newWireTestS3Provider(t, server.URL)

		status.Store(http.StatusConflict)
		body.Store(`<Error><Code>ConditionalRequestConflict</Code><Message>A conflicting operation occurred</Message></Error>`)
		_, err := p.PutObjectConditional(ctx, "data/key.txt", bytes.NewReader([]byte("x")), 1, provider.PutPrecondition{IfAbsent: true})
		require.True(t, provider.IsConditionalRequestConflict(err), "got %#v (%v)", err, err)
		require.False(t, provider.IsAlreadyExists(err))

		status.Store(http.StatusPreconditionFailed)
		body.Store(`<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`)
		_, err = p.PutObjectConditional(ctx, "data/key.txt", bytes.NewReader([]byte("x")), 1, provider.PutPrecondition{IfAbsent: true})
		require.True(t, provider.IsAlreadyExists(err), "got %#v (%v)", err, err)
		require.False(t, provider.IsConditionalRequestConflict(err))
		require.GreaterOrEqual(t, hits.Load(), int32(2))
	})
}
