// Package sandboxtest is the conformance suite for sandbox.Driver. It states
// the contract in the design's terms; a driver passes it or does not conform.
package sandboxtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

// Subject is one fresh driver under test. A hook that is nil skips the
// cases that need it.
type Subject struct {
	Driver sandbox.Driver
	// KeyPrefix is the TypeID prefix of the driver's Naming; every key the
	// suite uses carries it.
	KeyPrefix string
	// Plant makes the object (Kind, Box, Name, Fence) without going through
	// the driver; an empty token is a tokenless survivor.
	Plant func(o sandbox.Object)
	// Expire ends the box's sandbox the way a provider lifetime does.
	Expire func(box sandbox.Key)
	// FailTask makes the running task exit nonzero.
	FailTask func(box sandbox.Key, name string)
	// Advance moves the driver's time forward.
	Advance func(d time.Duration)
	// PlantVolume makes the box's create-time volume without going through
	// the driver. The cases that only mount a volume use it when EnsureVolume
	// is not built yet.
	PlantVolume func(box sandbox.Key) sandbox.Volume
	Bind        func(v sandbox.Volume)
	// Terminate leaves v present and terminating, as a delete that a finalizer holds does.
	Terminate        func(v sandbox.Volume)
	TerminateSandbox func(box sandbox.Key)
	ScheduleEvent    func(box sandbox.Key, reason, message string)
	// Unsupported names the operations that return errors.ErrUnsupported.
	// Run fails when a listed one works or an unlisted one is unsupported.
	Unsupported []string
	// Agent reaches the agent of a sandbox through Driver.Dial, for a driver
	// that serves the agent for a sandbox whose Boot names one.
	Agent AgentCaller
	// BeforeFileCommit runs hook in the agent before each file write commits, with the request context, and returns a restore func; nil skips the cancelled-write case.
	BeforeFileCommit func(hook func(context.Context)) (restore func())
	// SealedByOtherUser runs the sealed file cases that need the agent to run as another user than the box user,
	// such as root with an unprivileged ExecUID.
	SealedByOtherUser bool
	// ReservedPorts are the ports that PublicURL refuses.
	ReservedPorts []int
	// Workspace reaches the virtual workspace of a box; nil skips the workspace cases.
	Workspace *WorkspaceHooks
}

const (
	anyPort = 3000
	site    = "site"
	image   = "registry.example/box@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// Run runs every case against a fresh Subject from newSubject.
func Run(t *testing.T, newSubject func(t *testing.T) Subject) {
	t.Helper()
	runCases(t, cases, newSubject)
}

// RunWorkspace runs the workspace cases alone, for a driver in one of its workspace modes.
func RunWorkspace(t *testing.T, newSubject func(t *testing.T) Subject) {
	t.Helper()
	runCases(t, workspaceCases, newSubject)
	runCases(t, taskWorkspaceCases, newSubject)
}

// RunSealed runs the sealed file cases alone, for a subject whose agent runs as another user than its box user.
func RunSealed(t *testing.T, newSubject func(t *testing.T) Subject) {
	t.Helper()
	runCases(t, sealedCases, newSubject)
}

func runCases(t *testing.T, list []testCase, newSubject func(t *testing.T) Subject) {
	t.Helper()
	use := &usage{unsupported: map[string]bool{}, worked: map[string]bool{}}
	var listed []string
	defer func() { use.verify(t, listed) }()
	for _, c := range list {
		t.Run(c.name, func(t *testing.T) {
			s := newSubject(t)
			if s.KeyPrefix == "" {
				t.Fatal("Subject.KeyPrefix is empty")
			}
			listed = s.Unsupported
			s.Driver = skipUnsupported{t, s.Driver, use}
			if c.needs != nil && !c.needs(s) {
				t.Skip("subject lacks a capability this case needs")
			}
			c.run(t, s)
		})
	}
}

type testCase struct {
	name  string
	needs func(Subject) bool
	run   func(t *testing.T, s Subject)
}

var cases = concat(ownershipCases(), genCases(), sandboxCases, generationCases, volumeCases, taskCases, valueCases, agentCases, execCases, filesCases, sealedCases, streamCases, workspaceCases, taskWorkspaceCases, listCases())

func concat(groups ...[]testCase) []testCase {
	var all []testCase
	for _, g := range groups {
		all = append(all, g...)
	}
	return all
}

func snapshots(s Subject) bool { return s.Driver.Caps().Snapshots != nil }

func fence(epoch uint64, token string) sandbox.Fence {
	return sandbox.Fence{Epoch: epoch, Token: token}
}

func spec(b sandbox.Key, f sandbox.Fence, v sandbox.Volume) sandbox.Spec {
	return sandbox.Spec{Box: b, Fence: f, Image: image, Size: "small", Volume: v, Placement: sandbox.Placement{Arch: "arm64"}}
}

func volume(t *testing.T, d sandbox.Driver, b sandbox.Key, f sandbox.Fence) (sandbox.Volume, *sandbox.CreationPin) {
	t.Helper()
	e, err := d.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: b, Fence: f, Size: 1 << 30})
	if err != nil {
		t.Fatalf("EnsureVolume: %v", err)
	}
	return e.Volume, e.Pin
}

func boundVolume(t *testing.T, s Subject, b sandbox.Key, f sandbox.Fence) sandbox.Volume {
	t.Helper()
	v, _ := volume(t, s.Driver, b, f)
	if s.Bind != nil {
		s.Bind(v)
	}
	return v
}

// mountable returns a create-time volume for a case that only mounts it: the
// driver's own, else the planted one while EnsureVolume is unsupported.
func mountable(t *testing.T, s Subject, b sandbox.Key, f sandbox.Fence) sandbox.Volume {
	t.Helper()
	d := s.Driver
	if w, ok := d.(skipUnsupported); ok {
		d = w.Driver
	}
	e, err := d.EnsureVolume(t.Context(), sandbox.VolumeSpec{Box: b, Fence: f, Size: 1 << 30})
	if err != nil && errors.Is(err, errors.ErrUnsupported) {
		if s.PlantVolume == nil {
			t.Skip("driver does not support EnsureVolume and the subject plants no volume")
		}
		return s.PlantVolume(b)
	}
	if err != nil {
		t.Fatalf("EnsureVolume: %v", err)
	}
	return e.Volume
}

func create(t *testing.T, d sandbox.Driver, b sandbox.Key, f sandbox.Fence, v sandbox.Volume) sandbox.Created {
	t.Helper()
	c, err := d.Create(t.Context(), spec(b, f, v))
	if err != nil {
		t.Fatalf("Create(%v): %v", f, err)
	}
	return c
}

// objects lists the objects of kind that belong to b.
func objects(t *testing.T, d sandbox.Driver, kind sandbox.Kind, b sandbox.Key) []sandbox.Object {
	t.Helper()
	var out []sandbox.Object
	for o, err := range d.List(t.Context(), kind) {
		if err != nil {
			t.Fatalf("List(%d): %v", kind, err)
		}
		if o.Box == b {
			out = append(out, o)
		}
	}
	return out
}

func wantErr(t *testing.T, what string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s: err = %v, want %v", what, got, want)
	}
}

func phase(t *testing.T, d sandbox.Driver, b sandbox.Key) sandbox.Status {
	t.Helper()
	st, err := d.Inspect(t.Context(), b)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	return st
}

// listCases lists each kind on its own, so a kind that is unsupported skips
// only its case.
func listCases() []testCase {
	var out []testCase
	for _, k := range []sandbox.Kind{sandbox.KindSandbox, sandbox.KindTask, sandbox.KindVolume, sandbox.KindSnapshot, sandbox.KindEgress} {
		out = append(out, testCase{name: fmt.Sprintf("List answers for kind %d", k), run: func(t *testing.T, s Subject) {
			objects(t, s.Driver, k, s.box1())
		}})
	}
	return out
}

func (s Subject) key(n uint64) sandbox.Key {
	return sandbox.Key(fmt.Sprintf("%s_%026x", s.KeyPrefix, n))
}

func (s Subject) box1() sandbox.Key { return s.key(1) }

func (s Subject) box2() sandbox.Key { return s.key(2) }
