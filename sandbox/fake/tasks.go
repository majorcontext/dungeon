package fake

import (
	"context"
	"fmt"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

func taskHolder(k taskKey) string { return "task:" + string(k.box) + "/" + k.name }

// settle stops a task that ran past its deadline. The caller holds d.mu.
func (d *Driver) settle(t *task) {
	if t.exit == nil && t.limit > 0 && d.clk.Since(t.started) >= t.limit {
		t.exit = &sandbox.Exit{Code: -1, Reason: "DeadlineExceeded"}
	}
}

func (d *Driver) RunTask(_ context.Context, spec sandbox.TaskSpec) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, known := vocab.ShapeByClass[spec.Class]; spec.Class != "" && !known {
		return fmt.Errorf("fake: task %q has unknown size class %q", spec.Name, spec.Class)
	}
	if err := spec.ValidateExtra(); err != nil {
		return err
	}
	workspaces, err := d.taskWorkspaces(spec)
	if err != nil {
		return err
	}
	key := taskKey{spec.Box, spec.Name}
	if cur := d.tasks[key]; cur != nil {
		d.settle(cur)
		same := cur.fence.Token == spec.Fence.Token
		switch {
		case same && (cur.exit == nil || cur.exit.Code == 0):
			return nil
		case !same && !sandbox.Acts(cur.fence, spec.Fence, sandbox.ForCreate):
			return sandbox.ErrSuperseded
		}
		d.drop(key, cur)
	}
	for i, m := range spec.Mounts {
		if err := d.attach(m, taskHolder(key)); err != nil {
			for _, done := range spec.Mounts[:i] {
				d.detach(done, taskHolder(key))
			}
			return err
		}
	}
	t := &task{fence: spec.Fence, mounts: spec.Mounts, started: d.clk.Now(), limit: spec.Deadline, workspaces: workspaces}
	if d.TaskExit != nil {
		t.exit = d.TaskExit(spec)
	}
	d.tasks[key] = t
	return nil
}

func (d *Driver) drop(k taskKey, t *task) {
	for _, m := range t.mounts {
		d.detach(m, taskHolder(k))
	}
	delete(d.tasks, k)
}

func (d *Driver) TaskStatus(_ context.Context, b sandbox.Key, name, token string) (sandbox.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := d.tasks[taskKey{b, name}]
	if t == nil || t.fence.Token != token {
		return sandbox.Status{Phase: sandbox.PhaseGone}, nil
	}
	d.settle(t)
	if t.exit != nil {
		return sandbox.Status{Phase: sandbox.PhaseExited, Exit: t.exit, Since: t.started}, nil
	}
	return sandbox.Status{Phase: sandbox.PhaseRunning, Since: t.started}, nil
}

func (d *Driver) DeleteTask(_ context.Context, b sandbox.Key, name string, f sandbox.Fence) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := taskKey{b, name}
	t := d.tasks[key]
	if t == nil {
		return nil
	}
	if !sandbox.Acts(t.fence, f, sandbox.ForDelete) {
		return sandbox.ErrFenced
	}
	d.drop(key, t)
	return nil
}

// Plant stamps an object of o.Kind with o.Fence, as a survivor of an earlier
// control plane would be; an empty token is a tokenless survivor.
func (d *Driver) Plant(o sandbox.Object) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch o.Kind {
	case sandbox.KindSandbox:
		d.sandboxes[o.Box] = &live{fence: o.Fence, since: d.clk.Now()}
	case sandbox.KindTask:
		d.tasks[taskKey{o.Box, o.Name}] = &task{fence: o.Fence, started: d.clk.Now()}
	case sandbox.KindVolume:
		d.gen++
		d.volumes["vol-"+string(o.Box)] = &volume{box: o.Box, fence: o.Fence, gen: d.gen}
	case sandbox.KindSnapshot:
		d.snapshots["snap-planted-"+string(o.Box)] = &snapshot{box: o.Box, fence: o.Fence}
	case sandbox.KindEgress:
		d.egress[o.Box] = &egress{fence: o.Fence}
	case sandbox.KindBootSecret:
		d.boot[bootKey{o.Box, o.Fence.Epoch}] = o.Fence.Token
	}
}

// Expire ends b's sandbox as a provider lifetime does, freeing its volume.
func (d *Driver) Expire(b sandbox.Key) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if l := d.sandboxes[b]; l != nil {
		d.detach(l.created.Volume, "sandbox:"+string(b))
		l.exit = &sandbox.Exit{Reason: "ProviderTimeout"}
		if l.agent != nil {
			l.agent.Stop()
		}
	}
}

// FailTask makes b's running task exit nonzero.
func (d *Driver) FailTask(b sandbox.Key, name string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if t := d.tasks[taskKey{b, name}]; t != nil && t.exit == nil {
		t.exit = &sandbox.Exit{Code: 1}
	}
}
