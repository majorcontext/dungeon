package sandboxtest

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

var sandboxCases = []testCase{
	{name: "Inspect reports the class and events of a stockout", needs: func(s Subject) bool { return s.ScheduleEvent != nil }, run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(1, "a"), sandbox.Volume{})
		s.ScheduleEvent(s.box1(), "FailedScaleUp", "Node scale up in zones us-central1-f associated with this pod failed: GCE out of resources. Pod is at risk of not being scheduled.")
		sc := phase(t, s.Driver, s.box1()).Schedule
		if sc == nil || sc.Class != "stockout" || len(sc.Events) != 1 || sc.Events[0].Reason != "FailedScaleUp" {
			t.Fatalf("Schedule = %+v; want Class stockout and the FailedScaleUp event", sc)
		}
	}},
	{name: "Create under the same token returns the live sandbox unchanged", run: func(t *testing.T, s Subject) {
		v := mountable(t, s, s.box1(), fence(1, "a"))
		first := create(t, s.Driver, s.box1(), fence(1, "a"), v)
		if again := create(t, s.Driver, s.box1(), fence(1, "a"), v); !reflect.DeepEqual(again, first) {
			t.Fatalf("retry returned %+v, want %+v", again, first)
		}
	}},
	{name: "Create returns no pool access for a sandbox it did not adopt", run: func(t *testing.T, s Subject) {
		got := create(t, s.Driver, s.box1(), fence(1, "a"), sandbox.Volume{})
		if got.Adopted || !reflect.DeepEqual(got.Agent, sandbox.AgentAccess{}) {
			t.Fatalf("Created = %+v, want no adoption and zero Agent", got)
		}
	}},
	{name: "Create refuses an image tag", run: func(t *testing.T, s Subject) {
		sp := spec(s.box1(), fence(1, "a"), sandbox.Volume{})
		sp.Image = "registry.example/box:latest"
		if _, err := s.Driver.Create(t.Context(), sp); err == nil {
			t.Fatal("Create accepted a tag-only image")
		}
		if got := objects(t, s.Driver, sandbox.KindSandbox, s.box1()); len(got) != 0 {
			t.Fatalf("a refused Create left %d sandboxes", len(got))
		}
	}},
	{name: "Create takes a digest as the runtime source and refuses a tag", run: func(t *testing.T, s Subject) {
		sp := spec(s.box1(), fence(1, "a"), sandbox.Volume{})
		sp.RuntimeFrom = "registry.example/box:latest"
		if _, err := s.Driver.Create(t.Context(), sp); err == nil {
			t.Fatal("Create accepted a runtime source tag")
		}
		if got := objects(t, s.Driver, sandbox.KindSandbox, s.box1()); len(got) != 0 {
			t.Fatalf("a refused Create left %d sandboxes", len(got))
		}
		sp.RuntimeFrom = image
		if _, err := s.Driver.Create(t.Context(), sp); err != nil {
			t.Fatalf("Create with a digest runtime source: %v", err)
		}
	}},
	{name: "Inspect reports Running after Create and Gone after Delete", run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(1, "a"), sandbox.Volume{})
		if got := phase(t, s.Driver, s.box1()).Phase; got != sandbox.PhaseRunning {
			t.Fatalf("phase after Create = %d, want Running", got)
		}
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if got := phase(t, s.Driver, s.box1()).Phase; got != sandbox.PhaseGone {
			t.Fatalf("phase after Delete = %d, want Gone", got)
		}
		_, err := s.Driver.Dial(t.Context(), s.box1(), anyPort)
		wantErr(t, "Dial after Delete", err, sandbox.ErrUnreachable)
	}},
	{name: "Delete of a missing sandbox is not an error", run: func(t *testing.T, s Subject) {
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}},
	{name: "Delete keeps the volume and the volume remounts", run: func(t *testing.T, s Subject) {
		v, _ := volume(t, s.Driver, s.box1(), fence(1, "a"))
		create(t, s.Driver, s.box1(), fence(1, "a"), v)
		if err := s.Driver.Delete(t.Context(), s.box1(), fence(1, "a")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		got, err := s.Driver.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: s.box1(), Fence: fence(2, "b"), Existing: v})
		if err != nil || got.Volume != v {
			t.Fatalf("EnsureVolume(Existing) = %v, %v; want %v", got.Volume, err, v)
		}
		create(t, s.Driver, s.box1(), fence(2, "b"), v)
	}},
	{name: "Create replaces an earlier sandbox before the attach check", run: func(t *testing.T, s Subject) {
		v := mountable(t, s, s.box1(), fence(1, "a"))
		create(t, s.Driver, s.box1(), fence(1, "a"), v)
		create(t, s.Driver, s.box1(), fence(2, "b"), v)
	}},
	{name: "a second box cannot mount an attached volume", run: func(t *testing.T, s Subject) {
		v := mountable(t, s, s.box1(), fence(1, "a"))
		create(t, s.Driver, s.box1(), fence(1, "a"), v)
		_, err := s.Driver.Create(t.Context(), spec(s.box2(), fence(1, "b"), v))
		wantErr(t, "Create on an attached volume", err, sandbox.ErrInUse)
		sp := taskSpec(s.box1(), fence(1, "b"), taskName)
		sp.Mounts = []sandbox.Volume{v}
		wantErr(t, "RunTask on an attached volume", s.Driver.RunTask(t.Context(), sp), sandbox.ErrInUse)
	}},
	{name: "Dial to a missing sandbox wraps ErrUnreachable", run: func(t *testing.T, s Subject) {
		_, err := s.Driver.Dial(t.Context(), s.box1(), anyPort)
		wantErr(t, "Dial", err, sandbox.ErrUnreachable)
	}},
	{name: "egress is ready once ensured and idempotent per fence", run: func(t *testing.T, s Subject) {
		if ready, err := s.Driver.EgressReady(t.Context(), s.box1(), sandbox.EgressSpec{}); err != nil || ready {
			t.Fatalf("EgressReady before EnsureEgress = %v, %v", ready, err)
		}
		a, err := s.Driver.EnsureEgress(t.Context(), s.box1(), fence(1, "a"), sandbox.EgressSpec{})
		b, err2 := s.Driver.EnsureEgress(t.Context(), s.box1(), fence(1, "a"), sandbox.EgressSpec{})
		if err != nil || err2 != nil || a != b {
			t.Fatalf("EnsureEgress twice = %v %v, %v %v", a, err, b, err2)
		}
		if ready, err := s.Driver.EgressReady(t.Context(), s.box1(), sandbox.EgressSpec{}); err != nil || !ready {
			t.Fatalf("EgressReady after EnsureEgress = %v, %v", ready, err)
		}
	}},
	{name: "PublicURL gives a URL for an ordinary port, refuses the reserved ports, and the template matches it", needs: func(s Subject) bool { return s.Driver.Caps().PublicURL != nil }, run: func(t *testing.T, s Subject) {
		pub := s.Driver.Caps().PublicURL
		u, err := pub.PublicURL(t.Context(), s.box1(), 3000)
		if err != nil || u.Scheme != "https" || !strings.Contains(u.Host, "3000") {
			t.Fatalf("PublicURL(3000) = %v, %v, want an https URL naming the port", u, err)
		}
		tmpl, err := pub.PublicURLTemplate(t.Context(), s.box1(), "{port}")
		if err != nil || strings.Replace(tmpl, "{port}", "3000", 1) != u.String() {
			t.Fatalf("PublicURLTemplate = %q, %v, want the URL of port 3000 once {port} is replaced", tmpl, err)
		}
		for _, port := range append(slices.Clone(s.ReservedPorts), 0, 65536) {
			if u, err := pub.PublicURL(t.Context(), s.box1(), port); err == nil {
				t.Fatalf("PublicURL(%d) = %v, want a refusal", port, u)
			}
		}
	}},
	{name: "BoxFromLabel reverses the host label of PublicURL and refuses a label that names no box", needs: func(s Subject) bool { return s.Driver.Caps().PublicURL != nil }, run: func(t *testing.T, s Subject) {
		pub := s.Driver.Caps().PublicURL
		u, err := pub.PublicURL(t.Context(), s.box1(), 3000)
		if err != nil {
			t.Fatal(err)
		}
		label, ok := strings.CutSuffix(strings.SplitN(u.Host, ".", 2)[0], "-3000")
		if !ok {
			t.Fatalf("host %q does not end its first label in -3000", u.Host)
		}
		if got, err := pub.BoxFromLabel(label); err != nil || got != s.box1() {
			t.Fatalf("BoxFromLabel(%q) = %q, %v, want %q", label, got, err, s.box1())
		}
		for _, bad := range []string{"", "bx-", "nonsense", label + "x-y"} {
			if got, err := pub.BoxFromLabel(bad); !errors.Is(err, sandbox.ErrUnknownLabel) {
				t.Fatalf("BoxFromLabel(%q) = %q, %v, want ErrUnknownLabel", bad, got, err)
			}
		}
	}},
	{name: "DeleteBootSecret removes the planted secret only under its token", needs: func(s Subject) bool { return s.Plant != nil }, run: func(t *testing.T, s Subject) {
		s.Plant(sandbox.Object{Kind: sandbox.KindBootSecret, Box: s.box1(), Fence: fence(2, "a")})
		for _, row := range []struct {
			name   string
			caller sandbox.Fence
			err    error
			left   int
		}{
			{"another token", fence(2, "b"), sandbox.ErrFenced, 1},
			{"another epoch", fence(3, "a"), nil, 1},
			{"its token", fence(2, "a"), nil, 0},
			{"already gone", fence(2, "a"), nil, 0},
		} {
			if err := s.Driver.DeleteBootSecret(t.Context(), s.box1(), row.caller); !errors.Is(err, row.err) {
				t.Fatalf("%s: err = %v, want %v", row.name, err, row.err)
			}
			if got := len(objects(t, s.Driver, sandbox.KindBootSecret, s.box1())); got != row.left {
				t.Fatalf("%s: %d secrets left, want %d", row.name, got, row.left)
			}
		}
	}},
	{name: "EnsureEgress raises a lower stamp, never lowers one, and a call with no token stamps nothing", run: func(t *testing.T, s Subject) {
		spec := sandbox.EgressSpec{}
		stamp := func() sandbox.Fence { return objects(t, s.Driver, sandbox.KindEgress, s.box1())[0].Fence }
		if _, err := s.Driver.EnsureEgress(t.Context(), s.box1(), fence(2, "a"), spec); err != nil {
			t.Fatalf("EnsureEgress: %v", err)
		}
		for _, row := range []struct {
			name    string
			caller  sandbox.Fence
			wantErr error
			want    sandbox.Fence
		}{
			{"no token", sandbox.Fence{}, nil, fence(2, "a")},
			{"same epoch under another token", fence(2, "b"), nil, fence(2, "a")},
			{"below the stamp", fence(1, "c"), sandbox.ErrFenced, fence(2, "a")},
			{"above the stamp", fence(3, "d"), nil, fence(3, "d")},
		} {
			_, err := s.Driver.EnsureEgress(t.Context(), s.box1(), row.caller, spec)
			if !errors.Is(err, row.wantErr) || (row.wantErr == nil && err != nil) {
				t.Fatalf("%s: err = %v, want %v", row.name, err, row.wantErr)
			}
			if got := stamp(); got != row.want {
				t.Fatalf("%s: stamp = %v, want %v", row.name, got, row.want)
			}
		}
	}},
	{name: "a replace racing Delete never deletes the newer sandbox", run: func(t *testing.T, s Subject) {
		for i := range 50 {
			b := s.key(uint64(0x100 + i))
			create(t, s.Driver, b, fence(1, "old"), sandbox.Volume{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				if err := s.Driver.Delete(t.Context(), b, fence(1, "old")); err != nil && !errors.Is(err, sandbox.ErrFenced) {
					t.Errorf("Delete = %v, want nil or ErrFenced", err)
				}
			}()
			go func() {
				defer wg.Done()
				if _, err := s.Driver.Create(t.Context(), spec(b, fence(2, "new"), sandbox.Volume{})); err != nil {
					t.Errorf("Create: %v", err)
				}
			}()
			wg.Wait()
			if got := objects(t, s.Driver, sandbox.KindSandbox, b); len(got) != 1 || got[0].Fence != fence(2, "new") {
				t.Fatalf("after the race: %+v, want the newer sandbox alone", got)
			}
		}
	}},
	{name: "Inspect reports the fence of the holder", run: func(t *testing.T, s Subject) {
		if st, err := s.Driver.Inspect(t.Context(), s.box1()); err != nil || st.Holder != (sandbox.Fence{}) {
			t.Fatalf("Inspect of an absent sandbox = %+v, %v; want no holder", st, err)
		}
		create(t, s.Driver, s.box1(), fence(3, "held"), sandbox.Volume{})
		if st, err := s.Driver.Inspect(t.Context(), s.box1()); err != nil || st.Holder != fence(3, "held") {
			t.Fatalf("Inspect holder = %+v, %v; want %v", st.Holder, err, fence(3, "held"))
		}
	}},
	{name: "Inspect is never Gone while a replace is in flight", run: func(t *testing.T, s Subject) {
		create(t, s.Driver, s.box1(), fence(1, "t1"), sandbox.Volume{})
		var done atomic.Bool
		var gone atomic.Int32
		finished := make(chan struct{})
		t.Cleanup(func() { done.Store(true); <-finished })
		go func() {
			defer close(finished)
			for !done.Load() {
				if st, err := s.Driver.Inspect(t.Context(), s.box1()); err == nil && st.Phase == sandbox.PhaseGone {
					gone.Add(1)
				}
			}
		}()
		for e := uint64(2); e < 200; e++ {
			if _, err := s.Driver.Create(t.Context(), spec(s.box1(), fence(e, "t"+string(rune(e))), sandbox.Volume{})); err != nil {
				t.Fatalf("Create: %v", err)
			}
		}
		done.Store(true)
		<-finished
		if n := gone.Load(); n != 0 {
			t.Fatalf("Inspect reported Gone %d times during a replace", n)
		}
	}},
	{
		name:  "a provider lifetime end reports Exited ProviderTimeout",
		needs: func(s Subject) bool { return s.Expire != nil },
		run: func(t *testing.T, s Subject) {
			create(t, s.Driver, s.box1(), fence(1, "a"), sandbox.Volume{})
			s.Expire(s.box1())
			st := phase(t, s.Driver, s.box1())
			if st.Phase != sandbox.PhaseExited || st.Exit == nil || st.Exit.Reason != "ProviderTimeout" {
				t.Fatalf("status = %+v, want Exited ProviderTimeout", st)
			}
		},
	},
}
