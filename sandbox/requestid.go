package sandbox

import "context"

type ctxKeyRequestID struct{}

// WithRequestID stores the id of the request in flight on ctx. The driver records it on the objects that it creates.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyRequestID{}, id)
}

// RequestIDFromContext returns the id that WithRequestID stored, or "".
func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(ctxKeyRequestID{}).(string)
	return id
}
