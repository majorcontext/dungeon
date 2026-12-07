package redact

import (
	"context"
	"errors"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestDenied_CoversSecretShapes proves the denylist flags every secret
// shape the example observability redaction rule names (*_token, *_key,
// api_key/x-api-key, authorization, run_token/spawn_token, encryption key,
// the OTLP header env-var names) and leaves benign metadata alone. A secret
// exported on a span or log record is a live credential leak, so a miss
// here is the defect this guards.
func TestDenied_CoversSecretShapes(t *testing.T) {
	denied := []string{
		"authorization", "Authorization",
		"run_token", "spawn_token", "hibernate_token",
		"token", "TOKEN",
		"gatekeeper-token", "some_token",
		"gatekeeper_enc_key", "mcp-enc-key", "encrypted_key", "github_encrypted_token",
		"api_key", "apikey", "api-key", "x-api-key",
		"anthropic_api_key", "betterstack_api_key",
		"github_token_enc_key", "signing_key", "private_key",
		"encryption_key",
		"otel_exporter_otlp_headers", "otel_exporter_otlp_authorization",
		"password", "secret",
	}
	for _, k := range denied {
		if !Denied(k) {
			t.Errorf("Denied(%q) = false, want true (secret must never export)", k)
		}
	}

	allowed := []string{
		"box_id", "request_id", "spawn_mode", "warm_hit",
		"http_status", "reaper", "outcome", "repo", "ref", "node_provision_ms",
	}
	for _, k := range allowed {
		if Denied(k) {
			t.Errorf("Denied(%q) = true, want false (benign metadata must not be dropped)", k)
		}
	}
}

// TestScrubSecrets_RemovesFreeTextSecrets proves Scrub strips the
// high-value secret shapes a denylist cannot reach because the secret is
// IN the free text: a bearer token, a credentialed URL, and a name=value
// pair. This is what makes an error string or a log message safe to export.
func TestScrubSecrets_RemovesFreeTextSecrets(t *testing.T) {
	cases := []struct{ in, leaked string }{
		{"401 Unauthorized: Authorization: Bearer sk-live-abc123DEF", "sk-live-abc123DEF"},
		{"clone failed https://x-access-token:ghp_SECRETTOKEN@github.com/o/r.git", "ghp_SECRETTOKEN"},
		{"push rejected: run_token=rt-abc-secret expired", "rt-abc-secret"},
		{"resp: {\"api_key\":\"ak_livesecret\"}", "ak_livesecret"},
		// Bare, unlabeled provider tokens (defense-in-depth, no name= prefix).
		{"upstream said: ghp_baretokenABCDEFGH12345 rejected", "ghp_baretokenABCDEFGH12345"},
		{"anthropic error for sk-ant-api03-BAREsecretkey0001", "sk-ant-api03-BAREsecretkey0001"},
		{"slack webhook xoxb-123456789-BAREsecret failed", "xoxb-123456789-BAREsecret"},
	}
	for _, c := range cases {
		got := Scrub(c.in)
		if strings.Contains(got, c.leaked) {
			t.Errorf("Scrub(%q) still leaks %q: %q", c.in, c.leaked, got)
		}
		if !strings.Contains(got, "REDACTED") {
			t.Errorf("Scrub(%q) did not mark a redaction: %q", c.in, got)
		}
	}
}

// TestRecordSpanError_ExportsNoRawSecret proves a spawn-step error carrying
// a secret (a bearer token in a 401 body, a credentialed clone URL) exports
// NONE of it: RecordSpanError sets a scrubbed status description and never
// emits an exception event with the verbatim err. This is the span-side
// half of the mandatory redaction claim, which spans had none of before.
func TestRecordSpanError_ExportsNoRawSecret(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	_, span := tp.Tracer("test").Start(context.Background(), "sandbox.spawn.wait-ready")
	err := errors.New("wait ready: 401 Authorization: Bearer sk-live-LEAK123 for https://x-access-token:ghp_LEAK456@github.com/o/r.git")
	RecordSpanError(span, err)
	span.End()

	ended := sr.Ended()
	if len(ended) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(ended))
	}
	s := ended[0]

	if strings.Contains(s.Status().Description, "sk-live-LEAK123") || strings.Contains(s.Status().Description, "ghp_LEAK456") {
		t.Errorf("span status description leaked a secret: %q", s.Status().Description)
	}
	for _, e := range s.Events() {
		for _, a := range e.Attributes {
			v := a.Value.AsString()
			if strings.Contains(v, "sk-live-LEAK123") || strings.Contains(v, "ghp_LEAK456") {
				t.Errorf("span event %q attr %q leaked a secret: %q", e.Name, a.Key, v)
			}
		}
	}
}
