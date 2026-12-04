// Package redact removes secrets from text and span errors before export.
package redact

import (
	"regexp"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Denied reports whether an attribute key names a secret that must never
// leave this process on an exported span or log record. The denylist is
// one half of the mandatory redaction control for OTLP export
// (docs/observability.md); Scrub (free-text values and messages)
// is the other. A bearer token, a run/spawn token, an API key, or an
// encryption key on a span or log record would ship a live credential to
// the collector.
//
// The match is case-insensitive and covers, by shape rather than by an
// exhaustive name list:
//   - any key ending in "_token"/"-token" or "_key"/"-key", plus the bare
//     "token" (run_token, spawn_token, a future *_token; api_key,
//     anthropic_api_key, a future *_key);
//   - "authorization" and the OTLP header env-var names
//     (otel_exporter_otlp_headers / _authorization) -- the highest-value
//     secret in the process;
//   - any key naming an API key or an encryption key (contains "apikey"/
//     "api_key"/"api-key"/"enc_key"/"enc-key"/"encrypted"/"encryption"),
//     plus the generic "password"/"secret".
//
// It is deliberately broad: dropping one non-secret attribute costs a
// missing field on a trace; exporting one secret is a credential leak.
func Denied(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	switch k {
	case "authorization", "token", "password", "secret",
		"api_key", "apikey", "api-key", "x-api-key",
		"run_token", "spawn_token", "encryption_key",
		"otel_exporter_otlp_headers", "otel_exporter_otlp_authorization":
		return true
	}
	if strings.HasSuffix(k, "_token") || strings.HasSuffix(k, "-token") ||
		strings.HasSuffix(k, "_key") || strings.HasSuffix(k, "-key") {
		return true
	}
	for _, needle := range []string{"apikey", "api_key", "api-key", "enc_key", "enc-key", "encrypted", "encryption"} {
		if strings.Contains(k, needle) {
			return true
		}
	}
	return false
}

var (
	// reBearer matches an Authorization "Bearer <token>" run.
	reBearer = regexp.MustCompile(`(?i)bearer\s+[A-Za-z0-9._~+/=-]+`)
	// reURLCreds matches userinfo credentials embedded in a URL
	// (scheme://user:pass@host) -- e.g. a gatekeeper-authenticated clone
	// URL that reached an error string.
	reURLCreds = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.\-]*://)[^/\s:@]+:[^/\s@]+@`)
	// reKeyVal matches a "<secret-name>=<value>", "<secret-name>: <value>",
	// or JSON "<secret-name>":"<value>" pair in free text. The middle group
	// absorbs optional surrounding quotes so a JSON body redacts too.
	reKeyVal = regexp.MustCompile(`(?i)\b(authorization|api[_-]?key|access[_-]?token|refresh[_-]?token|run[_-]?token|spawn[_-]?token|token|secret|password|enc[_-]?key|encryption[_-]?key)\b("?\s*[:=]\s*"?)[^"\s,&}]+`)
	// reProviderToken matches a BARE provider token by its distinctive
	// prefix, with no "name=" label -- the case reKeyVal cannot see (a raw
	// sk-ant-.../ghp_.../github_pat_.../xox[b]-... in an error string). This
	// is defense in depth for a token that leaks unlabeled.
	reProviderToken = regexp.MustCompile(`(sk-ant-[A-Za-z0-9_-]{8,}|sk-[A-Za-z0-9]{16,}|gh[posur]_[A-Za-z0-9]{8,}|github_pat_[A-Za-z0-9_]{8,}|xox[baprs]-[A-Za-z0-9-]{8,}|AIza[A-Za-z0-9_-]{20,}|AKIA[0-9A-Z]{16})`)
)

// Scrub removes high-value secret shapes from a free-text string --
// an error message, a log message body, or a span status description --
// where a key-based denylist cannot reach (the secret is IN the text, not
// a structured attribute value). It is best-effort by pattern, the
// belt to Denied's suspenders: it catches a bearer token, a credentialed
// URL, and a "name=value"/"name: value" secret pair. Free text on a span
// or an exported message must still be kept secret-free BY CONTRACT (see
// docs/observability.md) -- this is defense in depth, not a licence to log
// secrets.
func Scrub(s string) string {
	if s == "" {
		return s
	}
	s = reBearer.ReplaceAllString(s, "Bearer [REDACTED]")
	s = reURLCreds.ReplaceAllString(s, "$1[REDACTED]@")
	s = reKeyVal.ReplaceAllString(s, "$1$2[REDACTED]")
	s = reProviderToken.ReplaceAllString(s, "[REDACTED]")
	return s
}

// RecordSpanError marks span as errored WITHOUT exporting the raw error
// text: it sets codes.Error with a Scrub'd description and never
// calls span.RecordError (which would emit an exception event carrying the
// verbatim err.Error(), the span-side leak the review found). Every span
// error path -- timedStep, spawnStepSpan, backstopSpan, the admission span --
// routes through here, so the "no secret on an exported span" claim holds
// process-wide. Spans stay metadata-only by contract; this closes
// the one free-text vector.
func RecordSpanError(span trace.Span, err error) {
	if err == nil {
		return
	}
	span.SetStatus(codes.Error, Scrub(err.Error()))
	span.SetAttributes(errorAttr)
}

var errorAttr = attribute.Bool("error", true)
