package cluster

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/majorcontext/dungeon/sandbox/redact"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/client-go/rest"

	"k8s.io/client-go/util/flowcontrol"
)

// slowRequestSpan is the least duration of an API request, and slowThrottleSpan of a
// client-side rate limit wait, that is worth a span of its own.
const (
	slowRequestSpan  = 200 * time.Millisecond
	slowThrottleSpan = 100 * time.Millisecond
)

// traced returns a copy of cfg that adds child spans for the slow Kubernetes
// requests and rate limit waits that a traced call makes, so a slow step names
// the call. Each client built from a copy keeps its own rate limiter.
func traced(base *rest.Config) *rest.Config {
	cfg := rest.CopyConfig(base)
	if cfg.RateLimiter == nil && cfg.QPS > 0 {
		cfg.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(cfg.QPS, cfg.Burst)
	}
	if cfg.RateLimiter != nil {
		cfg.RateLimiter = tracedLimiter{cfg.RateLimiter}
	}
	prev := cfg.WrapTransport
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if prev != nil {
			rt = prev(rt)
		}
		return tracedTransport{rt, time.Now}
	}
	return cfg
}

type tracedLimiter struct{ flowcontrol.RateLimiter }

func (l tracedLimiter) Wait(ctx context.Context) error {
	start := time.Now()
	err := l.RateLimiter.Wait(ctx)
	if d := time.Since(start); d >= slowThrottleSpan && trace.SpanFromContext(ctx).IsRecording() {
		_, span := tracer.Start(ctx, "sandbox.k8s.throttle", trace.WithTimestamp(start))
		span.End()
	}
	return err
}

type tracedTransport struct {
	next http.RoundTripper
	now  func() time.Time
}

func (t tracedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := t.now()
	resp, err := t.next.RoundTrip(req)
	ctx := req.Context()
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	if t.now().Sub(start) < slowRequestSpan && err == nil && status < 429 || !trace.SpanFromContext(ctx).IsRecording() {
		return resp, err
	}
	_, span := tracer.Start(ctx, "sandbox.k8s.request", trace.WithTimestamp(start), trace.WithAttributes(
		attribute.String("http.request.method", req.Method),
		attribute.String("k8s.resource", requestResource(req.URL.Path)),
		attribute.Int("http.response.status_code", status),
	))
	if err != nil {
		redact.RecordSpanError(span, err)
	}
	span.End()
	return resp, err
}

// requestResource names the resource a request path addresses without its
// namespace or object name: /api/v1/namespaces/ns/pods/name/log is "pods/log"
// and /api/v1/nodes/name is "nodes".
func requestResource(path string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	i := 0
	switch {
	case len(parts) > 0 && parts[0] == "api":
		i = 2
	case len(parts) > 0 && parts[0] == "apis":
		i = 3
	}
	if i+1 < len(parts) && parts[i] == "namespaces" && i+2 < len(parts) {
		i += 2
	}
	rest := parts[min(i, len(parts)):]
	switch {
	case len(rest) >= 3:
		return rest[0] + "/" + rest[2]
	case len(rest) > 0:
		return rest[0]
	}
	return ""
}
