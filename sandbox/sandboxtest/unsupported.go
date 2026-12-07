package sandboxtest

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net"
	"sync"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

// usage records, over a whole Run, which operations returned
// errors.ErrUnsupported and which did not. An operation that fails for any
// other reason counts as supported.
type usage struct {
	mu          sync.Mutex
	unsupported map[string]bool
	worked      map[string]bool
}

func (u *usage) note(op string, err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if errors.Is(err, errors.ErrUnsupported) {
		u.unsupported[op] = true
		return
	}
	u.worked[op] = true
}

// verify fails a Run in which a listed operation worked or an unlisted one
// returned ErrUnsupported, so the list names exactly what the driver lacks.
func (u *usage) verify(t *testing.T, listed []string) {
	t.Helper()
	want := map[string]bool{}
	for _, op := range listed {
		want[op] = true
	}
	for op := range u.unsupported {
		if !want[op] {
			t.Errorf("%s returned ErrUnsupported and is not in Subject.Unsupported", op)
		}
	}
	for op := range want {
		if u.worked[op] {
			t.Errorf("%s is in Subject.Unsupported and works; remove it from the list", op)
		}
	}
}

// skipUnsupported skips the case that calls an operation the driver reports
// as errors.ErrUnsupported. The operation must be in Subject.Unsupported.
type skipUnsupported struct {
	t *testing.T
	sandbox.Driver
	use *usage
}

func (s skipUnsupported) skip(op string, err error) error {
	s.use.note(op, err)
	if errors.Is(err, errors.ErrUnsupported) {
		s.t.Skipf("driver does not support %s: %v", op, err)
	}
	return err
}

func (s skipUnsupported) Create(ctx context.Context, sp sandbox.Spec) (sandbox.Created, error) {
	c, err := s.Driver.Create(ctx, sp)
	return c, s.skip("Create", err)
}

func (s skipUnsupported) Inspect(ctx context.Context, b sandbox.Key) (sandbox.Status, error) {
	st, err := s.Driver.Inspect(ctx, b)
	return st, s.skip("Inspect", err)
}

func (s skipUnsupported) Delete(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	return s.skip("Delete", s.Driver.Delete(ctx, b, f))
}

func (s skipUnsupported) RaiseFence(ctx context.Context, b sandbox.Key, f sandbox.Fence) (bool, error) {
	gone, err := s.Driver.RaiseFence(ctx, b, f)
	return gone, s.skip("RaiseFence", err)
}

func (s skipUnsupported) Dial(ctx context.Context, b sandbox.Key, port int) (net.Conn, error) {
	c, err := s.Driver.Dial(ctx, b, port)
	return c, s.skip("Dial", err)
}

func (s skipUnsupported) RunTask(ctx context.Context, sp sandbox.TaskSpec) error {
	return s.skip("RunTask", s.Driver.RunTask(ctx, sp))
}

func (s skipUnsupported) TaskStatus(ctx context.Context, b sandbox.Key, name, token string) (sandbox.Status, error) {
	st, err := s.Driver.TaskStatus(ctx, b, name, token)
	return st, s.skip("TaskStatus", err)
}

func (s skipUnsupported) DeleteTask(ctx context.Context, b sandbox.Key, name string, f sandbox.Fence) error {
	return s.skip("DeleteTask", s.Driver.DeleteTask(ctx, b, name, f))
}

func (s skipUnsupported) EnsureVolume(ctx context.Context, sp sandbox.VolumeSpec) (sandbox.Ensured, error) {
	e, err := s.Driver.EnsureVolume(ctx, sp)
	op := "EnsureVolume"
	if !sp.From.IsZero() {
		op = "EnsureVolume(From)"
	}
	return e, s.skip(op, err)
}

func (s skipUnsupported) DeleteVolume(ctx context.Context, v sandbox.Volume, f sandbox.Fence) error {
	return s.skip("DeleteVolume", s.Driver.DeleteVolume(ctx, v, f))
}

func (s skipUnsupported) DeletePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error {
	return s.skip("DeletePinned", s.Driver.DeletePinned(ctx, p, f))
}

func (s skipUnsupported) EnsureEgress(ctx context.Context, b sandbox.Key, f sandbox.Fence, spec sandbox.EgressSpec) (sandbox.Egress, error) {
	e, err := s.Driver.EnsureEgress(ctx, b, f, spec)
	return e, s.skip("EnsureEgress", err)
}

func (s skipUnsupported) EgressReady(ctx context.Context, b sandbox.Key, spec sandbox.EgressSpec) (bool, error) {
	ok, err := s.Driver.EgressReady(ctx, b, spec)
	return ok, s.skip("EgressReady", err)
}

func (s skipUnsupported) DeleteEgress(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	return s.skip("DeleteEgress", s.Driver.DeleteEgress(ctx, b, f))
}

func (s skipUnsupported) List(ctx context.Context, k sandbox.Kind) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		op := fmt.Sprintf("List(kind %d)", k)
		listed := false
		for o, err := range s.Driver.List(ctx, k) {
			listed = true
			s.skip(op, err)
			if !yield(o, err) {
				return
			}
		}
		if !listed {
			s.use.note(op, nil)
		}
	}
}
