package reflow

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode"

	"github.com/3leaps/gonimbus/pkg/opcheckpoint"
	"github.com/3leaps/gonimbus/pkg/provider"
)

// PathErrorOptions controls how local path errors cross the library boundary.
type PathErrorOptions struct {
	Verbose bool
}

// NewPathError returns either the default redacted message or the verbose
// diagnostic message when the caller explicitly opts in.
func NewPathError(defaultMessage string, verboseMessage string, opts PathErrorOptions) error {
	if opts.Verbose && verboseMessage != "" {
		return errors.New(verboseMessage)
	}
	return errors.New(defaultMessage)
}

// SanitizeOperationCauseMessage returns the redacted provider-error message
// used in reflow records, warnings, summaries, and checkpoint causes.
func SanitizeOperationCauseMessage(err error) string {
	if err == nil {
		return ""
	}
	if msg := credentialSentinelMessage(err); msg != "" {
		return msg
	}
	raw := strings.Join(strings.Fields(strings.TrimSpace(err.Error())), " ")
	if raw == "" {
		return ""
	}
	if operationCauseContainsCredentialMaterial(raw) {
		if root := operationCauseRootMessage(err); root != "" {
			return compactOperationErrorMessage(redactLocalCredentialPaths(root))
		}
		return "provider error redacted"
	}
	return redactOperationCauseMessage(raw)
}

// credentialSentinelMessage returns a safe, fixed typed message for credential
// failure sentinels independently of textual regex matching, so raw OAuth/SSO
// response payloads or local token cache details cannot leak.
func credentialSentinelMessage(err error) string {
	switch {
	case provider.IsCredentialsRefreshDisabled(err):
		return provider.ErrCredentialsRefreshDisabled.Error()
	case provider.IsCredentialsExpired(err):
		return provider.ErrCredentialsExpired.Error()
	case provider.IsCredentialsRefreshFailed(err), errors.Is(err, opcheckpoint.ErrCredentialsRefreshFailed):
		return "failed to refresh cached credentials"
	case provider.IsInvalidCredentials(err):
		return provider.ErrInvalidCredentials.Error()
	default:
		return ""
	}
}

// FormatErrorMessage combines an operator-facing prefix with a sanitized error.
func FormatErrorMessage(prefix string, err error) string {
	if err == nil {
		return prefix
	}
	if prefix == "" {
		return SanitizeOperationCauseMessage(err)
	}
	return fmt.Sprintf("%s: %s", prefix, SanitizeOperationCauseMessage(err))
}

var (
	operationCauseURLPattern              = regexp.MustCompile(`https?://[^\s"'<>]+`)
	operationCauseBearerPattern           = regexp.MustCompile(`(?i)(authorization\s*:\s*bearer\s+)[^,\s;]+`)
	operationCauseAuthBearerAnyPattern    = regexp.MustCompile(`(?i)\bauthorization\b[^\n]*?\bbearer\s+\S+`)
	operationCauseJSONSensitiveKeyPattern = regexp.MustCompile(`(?i)\\*"(refresh_token|access_token|id_token|client_secret|token|sessiontoken|authtoken|sig|x-amz-signature|x-amz-credential|x-amz-security-token|x-goog-signature|x-goog-credential|x-goog-security-token)\\*"\s*:`)
	operationCauseJSONOAuthPattern        = regexp.MustCompile(`(?i)\\*"(refresh_token|access_token|id_token|client_secret|token|sessiontoken|authtoken|sig|x-amz-signature|x-amz-credential|x-amz-security-token|x-goog-signature|x-goog-credential|x-goog-security-token)\\*"\s*:\s*\\*"[^"\\]*(?:\\*")?`)
	operationCauseKeyValuePattern         = regexp.MustCompile(`(?i)\b(x-amz-signature|x-amz-credential|x-amz-security-token|x-goog-signature|x-goog-credential|x-goog-security-token|aws_secret_access_key|aws_session_token|access_token|refresh_token|sessiontoken|authtoken|client_secret|sig|token)\s*[:=]\s*[^,\s;&]+`)
	// operationCauseLocalCredentialPathPattern matches local credential and
	// token-cache file paths (for example an SSO token cache file), which
	// would otherwise disclose a home directory.
	operationCauseLocalCredentialPathPattern = regexp.MustCompile(`[^\s,;"'()]*(?:\.aws|\.config[/\\]gcloud|[/\\]gcloud)[/\\][^\s,;"'():]*`)
	// operationCauseHomeCredentialPathPattern matches a home-rooted path that
	// reaches a credential directory, even when the user name contains spaces.
	operationCauseHomeCredentialPathPattern = regexp.MustCompile(`(?:[A-Za-z]:\\Users\\|/Users/|/home/)[^,;"'()\n]*?(?:\.aws|\.config[/\\]gcloud|AppData[/\\]Roaming[/\\]gcloud)[/\\][^\s,;"'():]*`)
	// operationCauseHomePathPattern matches any other home-rooted path token
	// (for example a credentials file at a custom location).
	operationCauseHomePathPattern            = regexp.MustCompile(`(?:[A-Za-z]:\\Users\\|/Users/|/home/)[^\s,;"'():]+`)
	operationCauseServiceAccountEmailPattern = regexp.MustCompile(`(?i)\b[a-z0-9._%+\-]+@[a-z0-9.\-]+\.gserviceaccount\.com\b`)
	operationCauseSensitiveNeedles           = []string{
		"x-amz-signature=",
		"x-amz-credential=",
		"x-amz-security-token=",
		"x-goog-signature=",
		"x-goog-credential=",
		"x-goog-security-token=",
		"authorization: bearer ",
		"authtoken=",
		"aws_secret_access_key",
		"aws_session_token",
		"sharedaccesssignature",
		"refresh_token",
		"access_token",
		"id_token",
		"client_secret",
	}
)

func operationCauseRootMessage(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return context.Canceled.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded.Error()
	case provider.IsCredentialsRefreshFailed(err), errors.Is(err, opcheckpoint.ErrCredentialsRefreshFailed):
		return "failed to refresh cached credentials"
	case provider.IsThrottled(err):
		return provider.ErrThrottled.Error()
	case provider.IsProviderUnavailable(err):
		return provider.ErrProviderUnavailable.Error()
	case provider.IsAccessDenied(err):
		return provider.ErrAccessDenied.Error()
	case provider.IsInvalidCredentials(err):
		return provider.ErrInvalidCredentials.Error()
	}
	var providerErr *provider.ProviderError
	if errors.As(err, &providerErr) && providerErr.Err != nil {
		return operationCauseRootMessage(providerErr.Err)
	}
	return ""
}

func operationCauseContainsCredentialMaterial(message string) bool {
	if operationCauseTextContainsCredentialMaterial(message) {
		return true
	}
	normalized, unresolved := normalizeForCredentialScan(message)
	if unresolved {
		return true
	}
	if normalized != message {
		return operationCauseTextContainsCredentialMaterial(normalized) || operationCauseContainsCredentialPath(normalized)
	}
	return false
}

func operationCauseContainsCredentialPath(message string) bool {
	return operationCauseHomeCredentialPathPattern.MatchString(message) ||
		operationCauseLocalCredentialPathPattern.MatchString(message)
}

func operationCauseTextContainsCredentialMaterial(message string) bool {
	lower := strings.ToLower(message)
	for _, needle := range operationCauseSensitiveNeedles {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	if strings.HasPrefix(lower, "sig=") || strings.Contains(lower, "?sig=") || strings.Contains(lower, "&sig=") {
		return true
	}
	if operationCauseServiceAccountEmailPattern.MatchString(message) {
		return true
	}
	if operationCauseJSONSensitiveKeyPattern.MatchString(message) ||
		operationCauseJSONOAuthPattern.MatchString(message) ||
		operationCauseBearerPattern.MatchString(message) ||
		operationCauseAuthBearerAnyPattern.MatchString(message) ||
		operationCauseKeyValuePattern.MatchString(message) {
		return true
	}
	for _, match := range operationCauseURLPattern.FindAllString(message, -1) {
		if operationCauseURLContainsCredentialMaterial(match) {
			return true
		}
	}
	return false
}

// normalizeForCredentialScan decodes JSON escape sequences (\uXXXX, \", \\,
// \/, \n, \r, \t, \f, \b) up to maxPasses times and compacts whitespace runs
// so escaped or whitespace-padded credential payloads cannot evade scanning.
// If escapes are still changing after maxPasses, unresolved is returned true
// so callers fail closed.
func normalizeForCredentialScan(s string) (string, bool) {
	const maxPasses = 8
	cur := s
	unresolved := false
	for pass := 0; pass < maxPasses; pass++ {
		next := decodeJSONEscapePass(cur)
		if next == cur {
			break
		}
		cur = next
		if pass == maxPasses-1 && decodeJSONEscapePass(cur) != cur {
			unresolved = true
		}
	}
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, cur)
	return strings.Join(strings.Fields(cleaned), " "), unresolved
}

func decodeJSONEscapePass(cur string) string {
	if !strings.ContainsRune(cur, '\\') {
		return cur
	}
	var b strings.Builder
	b.Grow(len(cur))
	for i := 0; i < len(cur); {
		if cur[i] == '\\' && i+1 < len(cur) {
			switch cur[i+1] {
			case '"':
				b.WriteByte('"')
				i += 2
				continue
			case '\\':
				b.WriteByte('\\')
				i += 2
				continue
			case '/':
				b.WriteByte('/')
				i += 2
				continue
			case 'n':
				b.WriteByte('\n')
				i += 2
				continue
			case 'r':
				b.WriteByte('\r')
				i += 2
				continue
			case 't':
				b.WriteByte('\t')
				i += 2
				continue
			case 'f':
				b.WriteByte('\f')
				i += 2
				continue
			case 'b':
				b.WriteByte('\b')
				i += 2
				continue
			case 'u':
				if i+6 <= len(cur) {
					if r, ok := decodeHex4(cur[i+2 : i+6]); ok {
						b.WriteRune(r)
						i += 6
						continue
					}
				}
			}
		}
		b.WriteByte(cur[i])
		i++
	}
	return b.String()
}

func decodeHex4(s string) (rune, bool) {
	if len(s) != 4 {
		return 0, false
	}
	var r rune
	for i := 0; i < 4; i++ {
		c := s[i]
		var nibble rune
		switch {
		case c >= '0' && c <= '9':
			nibble = rune(c - '0')
		case c >= 'a' && c <= 'f':
			nibble = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			nibble = rune(c-'A') + 10
		default:
			return 0, false
		}
		r = (r << 4) | nibble
	}
	return r, true
}

func operationCauseURLContainsCredentialMaterial(raw string) bool {
	u, err := url.Parse(strings.TrimRight(raw, ".,);]'\":"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return false
	}
	if u.User != nil {
		if u.User.Username() != "" {
			return true
		}
		if password, ok := u.User.Password(); ok && password != "" {
			return true
		}
	}
	for key := range u.Query() {
		if operationCauseSensitiveQueryKey(key) {
			return true
		}
	}
	return false
}

func redactLocalCredentialPaths(message string) string {
	message = operationCauseHomeCredentialPathPattern.ReplaceAllString(message, "<local-credential-path>")
	message = operationCauseLocalCredentialPathPattern.ReplaceAllString(message, "<local-credential-path>")
	return operationCauseHomePathPattern.ReplaceAllString(message, "<local-path>")
}

func redactOperationCauseMessage(message string) string {
	message = redactLocalCredentialPaths(message)
	message = operationCauseBearerPattern.ReplaceAllString(message, "${1}<redacted>")
	message = operationCauseAuthBearerAnyPattern.ReplaceAllString(message, "Authorization: Bearer <redacted>")
	message = operationCauseJSONOAuthPattern.ReplaceAllString(message, `"$1":"<redacted>"`)
	message = operationCauseKeyValuePattern.ReplaceAllStringFunc(message, func(match string) string {
		for i, r := range match {
			if r == '=' || r == ':' {
				return strings.TrimSpace(match[:i]) + string(r) + "<redacted>"
			}
		}
		return "<redacted>"
	})
	message = operationCauseURLPattern.ReplaceAllStringFunc(message, redactOperationCauseURL)
	return compactOperationErrorMessage(message)
}

func redactOperationCauseURL(raw string) string {
	trailing := ""
	for raw != "" {
		last := raw[len(raw)-1]
		if !strings.ContainsRune(".,);]'\":", rune(last)) {
			break
		}
		trailing = string(last) + trailing
		raw = raw[:len(raw)-1]
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return raw + trailing
	}
	if u.User != nil {
		u.User = url.User("<redacted>")
	}
	query := u.Query()
	for key := range query {
		query.Set(key, "<redacted>")
	}
	u.RawQuery = query.Encode()
	return u.String() + trailing
}

func operationCauseSensitiveQueryKey(key string) bool {
	switch strings.ToLower(key) {
	case "x-amz-signature", "x-amz-credential", "x-amz-security-token",
		"x-goog-signature", "x-goog-credential", "x-goog-security-token",
		"sig", "token", "access_token", "refresh_token", "sessiontoken", "authtoken", "client_secret":
		return true
	default:
		return false
	}
}

func compactOperationErrorMessage(message string) string {
	message = strings.Join(strings.Fields(strings.TrimSpace(message)), " ")
	const maxOperationCauseMessageLen = 2048
	if len(message) > maxOperationCauseMessageLen {
		return message[:maxOperationCauseMessageLen] + "..."
	}
	return message
}
