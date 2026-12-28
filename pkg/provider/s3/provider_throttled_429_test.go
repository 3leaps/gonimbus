package s3

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/3leaps/gonimbus/pkg/provider"
)

func TestWrapError_HTTP429And503Classification(t *testing.T) {
	p := &Provider{bucket: "test-bucket"}

	t.Run("smithy APIError TooManyRequests maps to ErrThrottled", func(t *testing.T) {
		for _, code := range []string{"TooManyRequests", "TooManyRequestsException", "ThrottlingException", "RateLimitExceeded", "SlowDown", "Throttling", "RequestLimitExceeded"} {
			err := p.wrapError("GetObject", "k", &smithy.GenericAPIError{Code: code, Message: "rate limited"})
			require.True(t, provider.IsThrottled(err), "code %s must map to ErrThrottled", code)
			require.False(t, provider.IsProviderUnavailable(err))
		}
	})

	t.Run("HTTP 429 with empty, numeric, or UnknownError APIError code maps to ErrThrottled", func(t *testing.T) {
		for _, code := range []string{"", "429", "UnknownError", "TooManyRequests", "RateLimitExceeded"} {
			raw := stubAPIWithHTTPStatusError{
				GenericAPIError: &smithy.GenericAPIError{Code: code, Message: "too many requests"},
				statusCode:      http.StatusTooManyRequests,
			}
			err := p.wrapError("HeadObject", "k", raw)
			require.True(t, provider.IsThrottled(err), "HTTP 429 with code=%q must map to ErrThrottled", code)
		}
		errBare := p.wrapError("HeadObject", "k", stubHTTPStatusError{code: http.StatusTooManyRequests, msg: "429"})
		require.True(t, provider.IsThrottled(errBare))
	})

	t.Run("explicit non-throttling API error codes on HTTP 429 or 503 never misclassify as ErrThrottled", func(t *testing.T) {
		for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
			for _, code := range []string{"AccessDenied", "Forbidden", "AllAccessDisabled", "AccountProblem", "InvalidAccessKeyId", "SignatureDoesNotMatch", "InvalidToken", "ExpiredToken", "NoSuchKey", "InvalidRange", "InvalidObjectState", "PreconditionFailed", "ConditionalRequestConflict"} {
				raw := stubAPIWithHTTPStatusError{
					GenericAPIError: &smithy.GenericAPIError{Code: code, Message: "non-throttle error"},
					statusCode:      status,
				}
				err := p.wrapError("GetObject", "k", raw)
				require.False(t, provider.IsThrottled(err), "status=%d code=%s must never map to ErrThrottled", status, code)
				require.False(t, provider.IsProviderUnavailable(err), "status=%d code=%s must never map to ErrProviderUnavailable", status, code)
			}
		}
	})

	t.Run("HTTP 503 preserves SlowDown as ErrThrottled and bare or UnknownError 503 as ErrProviderUnavailable", func(t *testing.T) {
		slowDown := stubAPIWithHTTPStatusError{
			GenericAPIError: &smithy.GenericAPIError{Code: "SlowDown", Message: "Please reduce your request rate."},
			statusCode:      http.StatusServiceUnavailable,
		}
		errSlow := p.wrapError("GetObject", "k", slowDown)
		require.True(t, provider.IsThrottled(errSlow))
		require.False(t, provider.IsProviderUnavailable(errSlow))

		for _, code := range []string{"", "503", "UnknownError", "ServiceUnavailable"} {
			unavail := stubAPIWithHTTPStatusError{
				GenericAPIError: &smithy.GenericAPIError{Code: code, Message: "Service Unavailable"},
				statusCode:      http.StatusServiceUnavailable,
			}
			errUnavail := p.wrapError("HeadObject", "k", unavail)
			require.True(t, provider.IsProviderUnavailable(errUnavail), "HTTP 503 with code=%q must map to ErrProviderUnavailable", code)
			require.False(t, provider.IsThrottled(errUnavail))
		}
	})
}

func TestS3ProviderWire_HTTP429WithAndWithoutBodyAnd503Parity(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/test-bucket/xml-429":
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusTooManyRequests)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>TooManyRequests</Code><Message>Slow down</Message><RequestId>req-1</RequestId></Error>`)
			}
		case "/test-bucket/bare-429":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/test-bucket/msgonly-429":
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Message>Rate limit</Message></Error>`)
		case "/test-bucket/slowdown-503":
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><RequestId>req-2</RequestId></Error>`)
			}
		case "/test-bucket/bare-503":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/test-bucket/msgonly-503":
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Message>Backend down</Message></Error>`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Disable SDK retries so the wire classification of a single response is tested deterministically.
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	p := newWireTestS3Provider(t, srv.URL)
	ctx := context.Background()

	_, _, err := p.GetRange(ctx, "xml-429", 0, 63)
	require.Error(t, err)
	require.True(t, provider.IsThrottled(err), "429 TooManyRequests XML on ranged GET: %v", err)

	_, err = p.Head(ctx, "bare-429")
	require.Error(t, err)
	require.True(t, provider.IsThrottled(err), "bare 429 on HEAD: %v", err)

	_, _, err = p.GetObject(ctx, "bare-429")
	require.Error(t, err)
	require.True(t, provider.IsThrottled(err), "bare 429 on GET: %v", err)

	_, _, err = p.GetRange(ctx, "slowdown-503", 0, 63)
	require.Error(t, err)
	require.True(t, provider.IsThrottled(err), "503 SlowDown XML on ranged GET: %v", err)

	_, err = p.Head(ctx, "bare-503")
	require.Error(t, err)
	require.True(t, provider.IsProviderUnavailable(err), "bare 503 on HEAD: %v", err)
	require.False(t, provider.IsThrottled(err))

	_, _, err = p.GetObject(ctx, "msgonly-429")
	require.Error(t, err)
	require.True(t, provider.IsThrottled(err), "message-only XML 429 on GET: %v", err)

	_, _, err = p.GetObject(ctx, "msgonly-503")
	require.Error(t, err)
	require.True(t, provider.IsProviderUnavailable(err), "message-only XML 503 on GET: %v", err)
}
