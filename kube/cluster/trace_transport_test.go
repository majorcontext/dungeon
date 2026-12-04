package cluster

import (
	"context"
	"net/http"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type slowOn struct {
	path string
	now  *time.Time
}

func (s slowOn) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == s.path {
		*s.now = s.now.Add(slowRequestSpan + time.Millisecond)
	}
	return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
}

func TestTracedTransportSpansOnlySlowRequests(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	old := tracer
	tracer = tp.Tracer("test")
	t.Cleanup(func() { tracer = old })
	now := time.Unix(1_700_000_000, 0)
	rt := tracedTransport{slowOn{"/api/v1/namespaces/ns/pods/p/log", &now}, func() time.Time { return now }}
	ctx, span := tp.Tracer("test").Start(context.Background(), "parent")
	defer span.End()
	for _, path := range []string{"/api/v1/namespaces/ns/pods/p", "/api/v1/namespaces/ns/pods/p/log"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://k"+path, nil)
		if _, err := rt.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for _, s := range rec.Ended() {
		for _, a := range s.Attributes() {
			if s.Name() == "sandbox.k8s.request" && a.Key == "k8s.resource" {
				got = append(got, a.Value.AsString())
			}
		}
	}
	for path, want := range map[string]string{"/api/v1/nodes/n1": "nodes", "/api/v1/persistentvolumes/pv-1": "persistentvolumes", "/apis/g.io/v1/namespaces/ns/sandboxclaims/c": "sandboxclaims", "/api/v1/namespaces/ns/pods": "pods"} {
		if r := requestResource(path); r != want {
			t.Errorf("requestResource(%q) = %q, want %q", path, r, want)
		}
	}
	if len(got) != 1 || got[0] != "pods/log" {
		t.Fatalf("request spans = %v, want only the slow pods/log request", got)
	}
}
