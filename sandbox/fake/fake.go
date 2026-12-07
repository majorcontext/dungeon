// Package fake is an in-memory sandbox.Driver that passes sandboxtest. It
// holds no real compute; it states the contract's rules in the plainest code.
package fake

import (
	"context"
	"fmt"
	"iter"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/agentclient"
	"github.com/majorcontext/dungeon/sandbox/clock"
	"github.com/majorcontext/dungeon/sandbox/imageref"
)

// Site is the site every fake value carries.
const Site = "site"

type live struct {
	fence   sandbox.Fence
	gen     uint64
	created sandbox.Created
	since   time.Time
	exit    *sandbox.Exit
	agent   AgentHost
	// workspace is the mode of the virtual workspace the sandbox serves; empty when it has none.
	workspace sandbox.WorkspaceMode
}

type volume struct {
	box     sandbox.Key
	fence   sandbox.Fence
	gen     int
	attach  int
	holder  string
	from    sandbox.Snapshot
	created sandbox.Volume

	bound, terminating bool
}

type snapshot struct {
	box    sandbox.Key
	fence  sandbox.Fence
	source string
}

type task struct {
	fence   sandbox.Fence
	mounts  []sandbox.Volume
	started time.Time
	limit   time.Duration
	exit    *sandbox.Exit
	// workspaces are the read-only trees of the task by mount path.
	workspaces map[string]workspaceFiles
}

type taskKey struct {
	box  sandbox.Key
	name string
}

type bootKey struct {
	box   sandbox.Key
	epoch uint64
}

type egress struct {
	fence    sandbox.Fence
	addr     sandbox.Egress
	template sandbox.CompanionTemplate
}

// Driver is the fake. Build it with New.
type Driver struct {
	clk       clock.Clock
	mu        sync.Mutex
	gen       int
	sandboxes map[sandbox.Key]*live
	volumes   map[string]*volume
	snapshots map[string]*snapshot
	tasks     map[taskKey]*task
	egress    map[sandbox.Key]*egress
	boot      map[bootKey]string

	// Mode is the mode the driver chooses for a virtual workspace; the zero value is mount.
	Mode     sandbox.WorkspaceMode
	TaskExit func(sandbox.TaskSpec) *sandbox.Exit
	// ReservedPorts are the ports that PublicURL refuses.
	ReservedPorts []int
	// Naming names the volumes of the fake.
	Naming sandbox.Naming
	// ProbePort is the port that CheckHarnessReachable dials.
	ProbePort int
	// AgentPort is the port that Dial serves the agent on.
	AgentPort int
	// AgentSealed advertises Caps.Sealer: set it only when StartAgent serves sealed files.
	AgentSealed bool
	// StartAgent serves the agent that a created sandbox boot file names; nil serves none.
	StartAgent func(boot sandbox.Secret) AgentHost
	agentOnce  sync.Once
	agent      *agentclient.Client
	repos      map[string]workspaceFiles      // "<repo>@<commit>" to the files of that commit
	overlays   map[sandbox.Key]workspaceFiles // mount: the overlay of a running sandbox
	checkouts  map[string]workspaceFiles      // materialize: the checkout on a disk, by volume ref
}

var _ sandbox.Driver = (*Driver)(nil)

// New returns an empty driver on clk; nil means the real clock.
func New(clk clock.Clock) *Driver {
	return &Driver{
		clk:       clock.Or(clk),
		sandboxes: map[sandbox.Key]*live{},
		volumes:   map[string]*volume{},
		snapshots: map[string]*snapshot{},
		tasks:     map[taskKey]*task{},
		egress:    map[sandbox.Key]*egress{},
		boot:      map[bootKey]string{},
		repos:     map[string]workspaceFiles{},
		overlays:  map[sandbox.Key]workspaceFiles{},
		checkouts: map[string]workspaceFiles{},
	}
}

func (d *Driver) Caps() sandbox.Caps {
	c := sandbox.Caps{Snapshots: d, Placer: d, PublicURL: d}
	if d.AgentPort > 0 && d.Naming.AgentBoxHeader != "" {
		d.agentOnce.Do(func() {
			d.agent = agentclient.New(agentclient.Config{Dial: d.Dial, Port: d.AgentPort, Naming: d.Naming})
		})
		c.Exec, c.Files, c.Filer = d.agent, d.agent, d.agent
		if d.AgentSealed {
			c.Sealer = d.agent
		}
	}
	return sandbox.NewCaps(c)
}

// Arch reports the architecture of every placement of the fake site.
func (d *Driver) Arch(sandbox.Placement) string { return "arm64" }

func volumeOf(site, ref string) (string, error) {
	if site != Site {
		return "", fmt.Errorf("fake: volume of site %q, want %q", site, Site)
	}
	return ref, nil
}

func (d *Driver) Create(_ context.Context, spec sandbox.Spec) (sandbox.Created, error) {
	if spec.Adopt {
		return sandbox.Created{}, nil
	}
	if spec.RuntimeFrom != "" {
		if err := imageref.ValidateDigest(spec.RuntimeFrom); err != nil {
			return sandbox.Created{}, err
		}
	}
	if err := imageref.ValidateDigest(spec.Image); err != nil {
		return sandbox.Created{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if cur := d.sandboxes[spec.Box]; cur != nil {
		switch sandbox.Classify(cur.fence, spec.Fence, sandbox.ForCreate) {
		case sandbox.OwnedSelf:
			return cur.created, nil
		case sandbox.OwnedEarlier:
			d.release(spec.Box, cur)
		default:
			return sandbox.Created{}, sandbox.ErrSuperseded
		}
	}
	if err := d.attach(spec.Volume, "sandbox:"+string(spec.Box)); err != nil {
		return sandbox.Created{}, err
	}
	if err := d.serveWorkspace(spec); err != nil {
		d.detach(spec.Volume, "sandbox:"+string(spec.Box))
		return sandbox.Created{}, err
	}
	c := sandbox.Created{Volume: spec.Volume}
	if len(spec.Boot) > 0 {
		d.boot[bootKey{spec.Box, spec.Fence.Epoch}] = spec.Fence.Token
	}
	d.sandboxes[spec.Box] = &live{fence: spec.Fence, created: c, since: d.clk.Now(), agent: d.startAgent(spec.Boot), workspace: spec.Workspace.Mode}
	return c, nil
}

// release detaches the volume of a sandbox that cannot write and drops it.
func (d *Driver) release(b sandbox.Key, l *live) {
	d.detach(l.created.Volume, "sandbox:"+string(b))
	if l.agent != nil {
		l.agent.Stop()
	}
	delete(d.overlays, b)
	delete(d.sandboxes, b)
}

func (d *Driver) attach(v sandbox.Volume, holder string) error {
	if v.IsZero() {
		return nil
	}
	ref, err := volumeOf(v.Site(), v.Ref())
	if err != nil {
		return err
	}
	vol := d.volumes[ref]
	switch {
	case vol == nil:
		return sandbox.ErrVolumeMissing
	case vol.holder != "" && vol.holder != holder:
		return sandbox.ErrInUse
	}
	vol.holder = holder
	vol.attach++
	return nil
}

func (d *Driver) detach(v sandbox.Volume, holder string) {
	if vol := d.volumes[v.Ref()]; vol != nil && vol.holder == holder {
		vol.holder = ""
	}
}

func (d *Driver) Inspect(_ context.Context, b sandbox.Key) (sandbox.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.sandboxes[b]
	switch {
	case l == nil:
		return sandbox.Status{Phase: sandbox.PhaseGone}, nil
	case l.exit != nil:
		return sandbox.Status{Phase: sandbox.PhaseExited, Exit: l.exit, Since: l.since, Holder: l.fence}, nil
	}
	return sandbox.Status{Phase: sandbox.PhaseRunning, Since: l.since, Holder: l.fence}, nil
}

func (d *Driver) Delete(_ context.Context, b sandbox.Key, f sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.sandboxes[b]
	if l == nil {
		return nil
	}
	held := l.fence
	held.Gen = l.gen
	if !sandbox.Acts(held, f, sandbox.ForDelete) {
		return sandbox.ErrFenced
	}
	d.release(b, l)
	return nil
}

func (d *Driver) RaiseFence(_ context.Context, b sandbox.Key, f sandbox.Fence) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.sandboxes[b]
	switch {
	case l == nil:
		return true, nil
	case l.fence.Epoch > f.Epoch:
		return false, sandbox.ErrFenced
	}
	l.gen = max(l.gen, f.Gen)
	return false, nil
}

func (d *Driver) Dial(ctx context.Context, b sandbox.Key, port int) (net.Conn, error) {
	d.mu.Lock()
	l := d.sandboxes[b]
	if l == nil || l.exit != nil {
		d.mu.Unlock()
		return nil, fmt.Errorf("%w: no running sandbox for %s", sandbox.ErrUnreachable, b)
	}
	host := l.agent
	d.mu.Unlock()
	if port == d.AgentPort && host != nil {
		return host.Dial(ctx)
	}
	c, peer := net.Pipe()
	_ = peer.Close()
	return c, nil
}

func (d *Driver) EnsureEgress(_ context.Context, b sandbox.Key, f sandbox.Fence, spec sandbox.EgressSpec) (sandbox.Egress, error) {
	tmpl, err := spec.Template()
	if err != nil {
		return sandbox.Egress{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if cur := d.egress[b]; cur != nil {
		if err := raiseStamp(&cur.fence, f); err != nil {
			return sandbox.Egress{}, err
		}
		cur.template = tmpl
		return cur.addr, nil
	}
	e := &egress{fence: f, addr: sandbox.Egress{Addr: "egress-" + string(b) + ":3128"}, template: tmpl}
	d.egress[b] = e
	return e.addr, nil
}

func (d *Driver) EgressReady(_ context.Context, b sandbox.Key, spec sandbox.EgressSpec) (bool, error) {
	tmpl, err := spec.Template()
	if err != nil {
		return false, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	cur := d.egress[b]
	return cur != nil && cur.template == tmpl, nil
}

func (d *Driver) DeleteEgress(_ context.Context, b sandbox.Key, f sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if cur := d.egress[b]; cur != nil {
		if !sandbox.Acts(cur.fence, f, sandbox.ForDelete) {
			return sandbox.ErrFenced
		}
		delete(d.egress, b)
	}
	return nil
}

func (d *Driver) DeleteBootSecret(_ context.Context, b sandbox.Key, f sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	token, ok := d.boot[bootKey{b, f.Epoch}]
	if !ok {
		return nil
	}
	if token != f.Token {
		return sandbox.ErrFenced
	}
	delete(d.boot, bootKey{b, f.Epoch})
	return nil
}

func (d *Driver) List(_ context.Context, kind sandbox.Kind) iter.Seq2[sandbox.Object, error] {
	d.mu.Lock()
	var out []sandbox.Object
	switch kind {
	case sandbox.KindSandbox:
		for b, l := range d.sandboxes {
			out = append(out, sandbox.Object{Kind: kind, Box: b, Fence: l.fence, Since: l.since, Workspace: l.workspace})
		}
	case sandbox.KindTask:
		for k, t := range d.tasks {
			d.settle(t)
			out = append(out, sandbox.Object{Kind: kind, Box: k.box, Name: k.name, Fence: t.fence, Since: t.started})
		}
	case sandbox.KindVolume:
		for ref, v := range d.volumes {
			out = append(out, sandbox.Object{Kind: kind, Box: v.box, Volume: sandbox.NewVolume(Site, ref), Fence: v.fence})
		}
	case sandbox.KindSnapshot:
		for ref, s := range d.snapshots {
			o := sandbox.Object{Kind: kind, Box: s.box, Snapshot: sandbox.NewSnapshot(Site, ref), Fence: s.fence, Ready: true, Bytes: 1}
			if s.source != "" {
				o.Volume = sandbox.NewVolume(Site, s.source)
			}
			out = append(out, o)
		}
	case sandbox.KindEgress:
		for b, e := range d.egress {
			out = append(out, sandbox.Object{Kind: kind, Box: b, Fence: e.fence})
		}
	case sandbox.KindBootSecret:
		for k, token := range d.boot {
			out = append(out, sandbox.Object{Kind: kind, Box: k.box, Fence: sandbox.Fence{Epoch: k.epoch, Token: token}})
		}
	}
	d.mu.Unlock()
	slices.SortFunc(out, func(a, b sandbox.Object) int {
		return compareObjects(a, b)
	})
	return func(yield func(sandbox.Object, error) bool) {
		for _, o := range out {
			if !yield(o, nil) {
				return
			}
		}
	}
}

func compareObjects(a, b sandbox.Object) int {
	if c := cmpString(string(a.Box), string(b.Box)); c != 0 {
		return c
	}
	return cmpString(a.Name+a.Volume.Ref()+a.Snapshot.Ref(), b.Name+b.Volume.Ref()+b.Snapshot.Ref())
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
