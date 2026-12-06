package sandboxtest

import (
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/vocab"
)

func taskStatus(t *testing.T, s Subject, name, token string) sandbox.Status {
	t.Helper()
	st, err := s.Driver.TaskStatus(t.Context(), s.box1(), name, token)
	if err != nil {
		t.Fatalf("TaskStatus: %v", err)
	}
	return st
}

var taskCases = []testCase{
	{name: "a task that never ran reads Gone", run: func(t *testing.T, s Subject) {
		if got := taskStatus(t, s, taskName, "a").Phase; got != sandbox.PhaseGone {
			t.Fatalf("phase of a task that never ran = %d, want Gone", got)
		}
	}},
	{name: "deleting a task that never ran is not an error", run: func(t *testing.T, s Subject) {
		if err := s.Driver.DeleteTask(t.Context(), s.box1(), taskName, fence(1, "a")); err != nil {
			t.Fatalf("DeleteTask: %v", err)
		}
	}},
	{name: "a task with an unknown size class is refused and starts nothing", run: func(t *testing.T, s Subject) {
		spec := taskSpec(s.box1(), fence(1, "a"), taskName)
		spec.Class = "huge"
		if err := s.Driver.RunTask(t.Context(), spec); err == nil {
			t.Fatal("RunTask accepted an unknown size class")
		}
		if got := objects(t, s.Driver, sandbox.KindTask, s.box1()); len(got) != 0 {
			t.Fatalf("%d tasks after a refused class, want 0", len(got))
		}
	}},
	{name: "a task with a known size class runs", run: func(t *testing.T, s Subject) {
		spec := taskSpec(s.box1(), fence(1, "a"), taskName)
		spec.Class = vocab.SizeClassSmall
		if err := s.Driver.RunTask(t.Context(), spec); err != nil {
			t.Fatalf("RunTask with a known class: %v", err)
		}
		if got := taskStatus(t, s, taskName, "a").Phase; got != sandbox.PhaseRunning {
			t.Fatalf("phase = %d, want Running", got)
		}
	}},
	{name: "two task names under one token are two tasks", run: func(t *testing.T, s Subject) {
		for _, n := range []string{"archive-export", "teardown"} {
			if err := s.Driver.RunTask(t.Context(), taskSpec(s.box1(), fence(1, "a"), n)); err != nil {
				t.Fatalf("RunTask(%s): %v", n, err)
			}
		}
		if got := objects(t, s.Driver, sandbox.KindTask, s.box1()); len(got) != 2 {
			t.Fatalf("%d tasks, want 2", len(got))
		}
	}},
	{name: "RunTask is idempotent on box, name and token while it runs", run: func(t *testing.T, s Subject) {
		for range 2 {
			if err := s.Driver.RunTask(t.Context(), taskSpec(s.box1(), fence(1, "a"), taskName)); err != nil {
				t.Fatalf("RunTask: %v", err)
			}
		}
		if got := objects(t, s.Driver, sandbox.KindTask, s.box1()); len(got) != 1 {
			t.Fatalf("%d tasks, want 1", len(got))
		}
	}},
	{name: "TaskStatus with another token does not see this token's task", run: func(t *testing.T, s Subject) {
		if err := s.Driver.RunTask(t.Context(), taskSpec(s.box1(), fence(1, "a"), taskName)); err != nil {
			t.Fatalf("RunTask: %v", err)
		}
		if got := taskStatus(t, s, taskName, "b").Phase; got != sandbox.PhaseGone {
			t.Fatalf("phase for another token = %d, want Gone", got)
		}
		if got := taskStatus(t, s, taskName, "a").Phase; got != sandbox.PhaseRunning {
			t.Fatalf("phase for the task's token = %d, want Running", got)
		}
	}},
	{
		name:  "a failed task runs again under the same token",
		needs: func(s Subject) bool { return s.FailTask != nil },
		run: func(t *testing.T, s Subject) {
			if err := s.Driver.RunTask(t.Context(), taskSpec(s.box1(), fence(1, "a"), taskName)); err != nil {
				t.Fatalf("RunTask: %v", err)
			}
			s.FailTask(s.box1(), taskName)
			if st := taskStatus(t, s, taskName, "a"); st.Phase != sandbox.PhaseExited || st.Exit == nil || st.Exit.Code == 0 {
				t.Fatalf("status after failure = %+v, want Exited nonzero", st)
			}
			if err := s.Driver.RunTask(t.Context(), taskSpec(s.box1(), fence(1, "a"), taskName)); err != nil {
				t.Fatalf("RunTask again: %v", err)
			}
			if got := taskStatus(t, s, taskName, "a").Phase; got != sandbox.PhaseRunning {
				t.Fatalf("phase after rerun = %d, want Running", got)
			}
		},
	},
	{
		name:  "Deadline stops a hung task",
		needs: func(s Subject) bool { return s.Advance != nil },
		run: func(t *testing.T, s Subject) {
			sp := taskSpec(s.box1(), fence(1, "a"), taskName)
			sp.Deadline = time.Minute
			if err := s.Driver.RunTask(t.Context(), sp); err != nil {
				t.Fatalf("RunTask: %v", err)
			}
			s.Advance(time.Minute - time.Second)
			if got := taskStatus(t, s, taskName, "a").Phase; got != sandbox.PhaseRunning {
				t.Fatalf("phase before the deadline = %d, want Running", got)
			}
			s.Advance(time.Second)
			if st := taskStatus(t, s, taskName, "a"); st.Phase != sandbox.PhaseExited || st.Exit == nil || st.Exit.Reason != "DeadlineExceeded" {
				t.Fatalf("status at the deadline = %+v, want Exited DeadlineExceeded", st)
			}
		},
	},
}
