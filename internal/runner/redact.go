package runner

import (
	"regexp"
	"strings"
)

const redactedPlaceholder = "[REDACTED]"

var (
	// PEM private key blocks (complete or truncated at the stderr buffer cap).
	pemPrivateKeyRe = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`)

	// Credentials embedded in URLs: scheme://user:password@host.
	urlUserInfoRe = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:)([^/\s@]+)(@)`)

	// Authorization / Proxy-Authorization headers or key-value assignments (with optional auth scheme).
	authHeaderRe = regexp.MustCompile(`(?i)\b((?:proxy-)?authorization\s*[:=]\s*(?:(?:bearer|basic|token|digest|aws4-hmac-sha256)\s+)?)(\[REDACTED\]|"[^"]*"|'[^']*'|[^\s,;'"}\])>]+)`)

	// Standalone Bearer tokens (e.g. "Bearer <token>").
	bearerTokenRe = regexp.MustCompile(`(?i)\b(bearer\s+)(\[REDACTED\]|"[^"]*"|'[^']*'|[^\s,;'"}\])>]+)`)

	// Standalone Basic base64 credentials (e.g. "Basic dXNlcjpwYXNz").
	basicTokenRe = regexp.MustCompile(`(?i)\b(basic\s+)([A-Za-z0-9+/]{8,}={0,2})\b`)

	// JSON-style quoted key/value secrets: "access_token": "value".
	jsonSecretKVRe = regexp.MustCompile(`(?i)(["'](?:[A-Za-z0-9_.-]*(?:token|secret|password|passwd|pwd|passphrase|api[_-]?key|access[_-]?key|auth[_-]?key|private[_-]?key|signing[_-]?key|session[_-]?key|client[_-]?key|master[_-]?key|encryption[_-]?key|apikey|authkey|credential|credentials|authorization|cookie|jwt))["']\s*:\s*)(["'])([^"']*)(["'])`)

	// Key=value or Key: value secrets (env vars, query params, HTTP headers, YAML, logfmt, --flag=value).
	// Bare "key" and "auth" only match '=' (not ':') to avoid false positives on SSH "public key: /path" or "auth: failed".
	secretKVRe = regexp.MustCompile(`(?i)(^|[\s?&;,({\[-])((?:[A-Za-z0-9_.-]*(?:token|secret|password|passwd|pwd|passphrase|api[_-]?key|access[_-]?key|auth[_-]?key|private[_-]?key|signing[_-]?key|session[_-]?key|client[_-]?key|master[_-]?key|encryption[_-]?key|apikey|authkey|credential|credentials|cookie|jwt)\s*[:=]|(?:key|auth)\s*=)\s*)(\[REDACTED\]|"[^"]*"|'[^']*'|[^\s&;,\]\})"'>]+)`)

	// Space-separated secret CLI flags: --token <val>, --password <val>, --api-key <val>, etc.
	secretFlagRe = regexp.MustCompile(`(?i)(^|\s)(--[A-Za-z0-9_-]*(?:token|secret|password|passwd|passphrase|api-key|access-key|auth-key|private-key)\s+)(\[REDACTED\]|"[^"]*"|'[^']*'|[^\s"']+)`)

	// JSON Web Tokens (header.payload.signature, where header is base64url JSON starting with eyJ).
	jwtRe = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]*`)

	// Well-known provider token prefixes (GitHub, GitLab, Slack, OpenAI/Stripe, Tailscale, AWS access key IDs).
	knownTokenPrefixRe = regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9_]{16,}|github_pat_[A-Za-z0-9_]{16,}|glpat-[A-Za-z0-9_-]{16,}|xox[baprs]-[A-Za-z0-9-]{16,}|sk-(?:proj-|live-|test-)?[A-Za-z0-9_-]{16,}|tskey-[A-Za-z0-9_-]{16,}|(?:AKIA|ASIA)[0-9A-Z]{16})\b`)

	// Candidate long hex / base64 / base64url token spans (filtered by looksLikeLongSecretToken).
	longTokenCandidateRe = regexp.MustCompile(`[A-Za-z0-9+/_-]{24,}={0,2}`)
)

// redactStderr scrubs token-like values (bearer/basic tokens, key=value secrets,
// URL credentials, PEM private keys, JWTs, provider tokens, and long hex/base64 values)
// from captured subprocess stderr before surfacing it in user-facing errors.
func redactStderr(s string) string {
	if s == "" {
		return ""
	}
	s = pemPrivateKeyRe.ReplaceAllString(s, redactedPlaceholder)
	s = urlUserInfoRe.ReplaceAllString(s, "${1}"+redactedPlaceholder+"${3}")
	s = replaceSubmatchValue(authHeaderRe, s, 1, 2)
	s = replaceSubmatchValue(bearerTokenRe, s, 1, 2)
	s = basicTokenRe.ReplaceAllStringFunc(s, func(m string) string {
		sub := basicTokenRe.FindStringSubmatch(m)
		if len(sub) < 3 || !looksLikeBasicCred(sub[2]) {
			return m
		}
		return sub[1] + redactedPlaceholder
	})
	s = jsonSecretKVRe.ReplaceAllStringFunc(s, func(m string) string {
		sub := jsonSecretKVRe.FindStringSubmatch(m)
		if len(sub) < 5 || sub[3] == "" || sub[3] == redactedPlaceholder {
			return m
		}
		return sub[1] + sub[2] + redactedPlaceholder + sub[4]
	})
	s = replaceSubmatchValue(secretKVRe, s, 2, 3)
	s = replaceSubmatchValue(secretFlagRe, s, 2, 3)
	s = jwtRe.ReplaceAllString(s, redactedPlaceholder)
	s = knownTokenPrefixRe.ReplaceAllString(s, redactedPlaceholder)
	s = redactLongTokens(s)
	return s
}

func replaceSubmatchValue(re *regexp.Regexp, s string, prefixEndGroup, valGroup int) string {
	return re.ReplaceAllStringFunc(s, func(m string) string {
		sub := re.FindStringSubmatch(m)
		if len(sub) <= valGroup {
			return m
		}
		val := sub[valGroup]
		if val == "" || val == redactedPlaceholder {
			return m
		}
		var prefix strings.Builder
		for i := 1; i <= prefixEndGroup; i++ {
			prefix.WriteString(sub[i])
		}
		if (strings.HasPrefix(val, `"`) && strings.HasSuffix(val, `"`)) ||
			(strings.HasPrefix(val, `'`) && strings.HasSuffix(val, `'`)) {
			inner := val[1 : len(val)-1]
			if inner == "" || inner == redactedPlaceholder {
				return m
			}
			q := val[:1]
			return prefix.String() + q + redactedPlaceholder + q
		}
		return prefix.String() + redactedPlaceholder
	})
}

func looksLikeBasicCred(val string) bool {
	if strings.HasSuffix(val, "=") {
		return true
	}
	var upper, lower, digits int
	hasSymbol := false
	for _, r := range val {
		switch {
		case r >= 'A' && r <= 'Z':
			upper++
		case r >= 'a' && r <= 'z':
			lower++
		case r >= '0' && r <= '9':
			digits++
		case r == '+' || r == '/':
			hasSymbol = true
		}
	}
	if hasSymbol || (digits > 0 && (upper > 0 || lower > 0)) {
		return true
	}
	return upper > 0 && lower > 0 && !isTitleCaseWord(val)
}

func isTitleCaseWord(s string) bool {
	if len(s) < 2 {
		return false
	}
	if s[0] < 'A' || s[0] > 'Z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < 'a' || s[i] > 'z' {
			return false
		}
	}
	return true
}

func redactLongTokens(s string) string {
	return longTokenCandidateRe.ReplaceAllStringFunc(s, func(tok string) string {
		if looksLikePath(tok) {
			parts := strings.Split(tok, "/")
			changed := false
			for i, part := range parts {
				if looksLikeLongSecretToken(part) {
					parts[i] = redactedPlaceholder
					changed = true
				}
			}
			if changed {
				return strings.Join(parts, "/")
			}
			return tok
		}
		if looksLikeLongSecretToken(tok) {
			return redactedPlaceholder
		}
		return tok
	})
}

func looksLikePath(tok string) bool {
	if !strings.ContainsRune(tok, '/') {
		return false
	}
	// Standard base64 never mixes '/' with '-' or '_'.
	if strings.ContainsAny(tok, "-_") {
		return true
	}
	if !strings.HasPrefix(tok, "/") {
		return false
	}
	// Leading '/' is normally a Unix/URL path unless it looks strongly like a standard base64 token.
	if strings.ContainsRune(tok, '+') {
		return false
	}
	var upper, digits int
	for _, r := range tok {
		switch {
		case r >= 'A' && r <= 'Z':
			upper++
		case r >= '0' && r <= '9':
			digits++
		}
	}
	return upper*4 < len(tok) || digits < 2
}

func looksLikeLongSecretToken(tok string) bool {
	if len(tok) < 24 {
		return false
	}

	// 1. Long hex (32+ hex characters, with optional 0x prefix).
	hexPart := tok
	if strings.HasPrefix(hexPart, "0x") || strings.HasPrefix(hexPart, "0X") {
		hexPart = hexPart[2:]
	}
	if len(hexPart) >= 32 && isHex(hexPart) {
		return true
	}

	// Standard base64 uses '+'/'/' and never mixes them with '-'/'_'.
	hasSlash := strings.ContainsRune(tok, '/')
	hasPlus := strings.ContainsRune(tok, '+')
	hasDashOrUnder := strings.ContainsAny(tok, "-_")
	if (hasSlash || hasPlus) && hasDashOrUnder {
		return false
	}

	hasEq := strings.HasSuffix(tok, "=")
	body := strings.TrimRight(tok, "=")
	// Base64 '=' padding only appears as 1 or 2 trailing characters.
	if len(tok)-len(body) > 2 || strings.ContainsRune(body, '=') {
		return false
	}

	var upper, lower, digits int
	for _, r := range body {
		switch {
		case r >= 'A' && r <= 'Z':
			upper++
		case r >= 'a' && r <= 'z':
			lower++
		case r >= '0' && r <= '9':
			digits++
		}
	}

	// 2. Padded base64 / base64url (24+ chars ending with '=' or '==').
	if hasEq && len(tok) >= 24 {
		classes := 0
		if upper > 0 {
			classes++
		}
		if lower > 0 {
			classes++
		}
		if digits > 0 {
			classes++
		}
		if hasPlus || hasSlash {
			classes++
		}
		return classes >= 2
	}

	// 3. Unpadded long base64 / base64url / high-entropy opaque tokens (32+ chars).
	if len(tok) < 32 {
		return false
	}
	if upper > 0 && lower > 0 && digits > 0 {
		return true
	}
	if hasPlus && ((upper > 0 && lower > 0) || (digits > 0 && (upper > 0 || lower > 0))) {
		return true
	}
	if !hasDashOrUnder && !hasSlash && upper >= 8 && lower >= 8 {
		return true
	}
	return false
}

func isHex(s string) bool {
	if len(s) == 0 {
		return false
	}
	for _, r := range s {
		switch {
		case (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F'):
		default:
			return false
		}
	}
	return true
}
