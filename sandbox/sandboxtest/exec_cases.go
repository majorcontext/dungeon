package sandboxtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

func hasExec(s Subject) bool { return hasAgent(s) && s.Driver.Caps().Exec != nil }

func hasFiles(s Subject) bool { return hasAgent(s) && s.Driver.Caps().Files != nil }

func execSandbox(t *testing.T, s Subject) sandbox.AgentAccess {
	t.Helper()
	m := agentMaterial(t, s, 1)
	agentSandbox(t, s, s.box1(), s.box1(), 5, m)
	return sandbox.AgentAccess{Pin: m.Pin, Token: m.Token, Epoch: 5}
}

var execCases = []testCase{
	{name: "Exec returns the exit code, stdout and stderr of the command", needs: hasExec, run: func(t *testing.T, s Subject) {
		a := execSandbox(t, s)
		got, err := s.Driver.Caps().Exec.Exec(t.Context(), s.box1(), a, sandbox.ExecCommand{Cmd: []string{"sh", "-c", "echo out; echo err >&2; exit 3"}})
		want := sandbox.ExecResult{ExitCode: 3, Stdout: "out\n", Stderr: "err\n"}
		if err != nil || got != want {
			t.Fatalf("Exec = %+v, %v; want %+v", got, err, want)
		}
	}},
	{name: "Exec fails with a deadline error when the command outlives its timeout", needs: hasExec, run: func(t *testing.T, s Subject) {
		a := execSandbox(t, s)
		_, err := s.Driver.Caps().Exec.Exec(t.Context(), s.box1(), a, sandbox.ExecCommand{Cmd: []string{"sleep", "30"}, Timeout: 200 * time.Millisecond})
		wantErr(t, "Exec past its timeout", err, context.DeadlineExceeded)
	}},
	{name: "ReadFile fails for a name that the agent does not serve and is not a refusal", needs: hasFiles, run: func(t *testing.T, s Subject) {
		a := execSandbox(t, s)
		_, err := s.Driver.Caps().Files.ReadFile(t.Context(), s.box1(), a, "no-such-file")
		if err == nil || errors.Is(err, sandbox.ErrAgentRefused) {
			t.Fatalf("ReadFile = %v, want a not-found failure", err)
		}
	}},
}
