package sandboxtest

import (
	"bytes"
	"context"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
)

func startProcess(ctx context.Context, t *testing.T, s Subject, req sandbox.StreamRequest) sandbox.Process {
	t.Helper()
	a := execSandbox(t, s)
	p, err := s.Driver.Caps().Exec.Start(ctx, s.box1(), a, req)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func pause(ctx context.Context, d time.Duration) {
	c, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-c.Done()
}

func waitGone(ctx context.Context, t *testing.T, s Subject, marker string) {
	t.Helper()
	m := agentMaterial(t, s, 1)
	a := sandbox.AgentAccess{Pin: m.Pin, Token: m.Token, Epoch: 5}
	for deadline := time.Now().Add(10 * time.Second); ; pause(ctx, 100*time.Millisecond) {
		res, err := s.Driver.Caps().Exec.Exec(ctx, s.box1(), a, sandbox.ExecCommand{Cmd: []string{"sh", "-c", "grep -la 'sleep[^a-z]" + marker + "' /proc/[0-9]*/cmdline"}})
		if err != nil {
			t.Fatalf("Exec: %v", err)
		}
		if res.ExitCode == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the command still runs: %q; members: %s", res.Stdout, orphanDump(ctx, s, a, marker))
		}
	}
}

func orphanDump(ctx context.Context, s Subject, a sandbox.AgentAccess, marker string) string {
	script := "for f in $(grep -la 'sleep[^a-z]" + marker + "' /proc/[0-9]*/cmdline); do p=${f#/proc/}; p=${p%/cmdline}; " +
		"set -- $(sed 's/.*) //' /proc/$p/stat); if kill -0 -$3 2>/dev/null; then g=ok; else g=ESRCH; fi; " +
		"echo \"pid=$p state=$1 ppid=$2 pgrp=$3 group-kill-probe=$g\"; done"
	res, err := s.Driver.Caps().Exec.Exec(ctx, s.box1(), a, sandbox.ExecCommand{Cmd: []string{"sh", "-c", script}})
	if err != nil {
		return err.Error()
	}
	return res.Stdout
}

func drain(t *testing.T, r io.Reader) string {
	t.Helper()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(b)
}

var streamCases = []testCase{
	{name: "Start keeps stdout and stderr apart and reports the exit code", needs: hasExec, run: func(t *testing.T, s Subject) {
		p := startProcess(t.Context(), t, s, sandbox.StreamRequest{Cmd: []string{"sh", "-c", "echo out; echo err >&2; exit 3"}})
		code, err := p.Wait()
		if code != 3 || err != nil {
			t.Fatalf("Wait = %d, %v; want 3, nil", code, err)
		}
		if got := drain(t, p.Stdout()); got != "out\n" {
			t.Fatalf("stdout = %q", got)
		}
		if got := drain(t, p.Stderr()); got != "err\n" {
			t.Fatalf("stderr = %q", got)
		}
	}},
	{name: "Start delivers stdin to the command until stdin closes", needs: hasExec, run: func(t *testing.T, s Subject) {
		p := startProcess(t.Context(), t, s, sandbox.StreamRequest{Cmd: []string{"cat"}})
		if _, err := p.Stdin().Write([]byte("hello ")); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Stdin().Write([]byte("world")); err != nil {
			t.Fatal(err)
		}
		if err := p.Stdin().Close(); err != nil {
			t.Fatal(err)
		}
		if code, err := p.Wait(); code != 0 || err != nil {
			t.Fatalf("Wait = %d, %v; want 0, nil", code, err)
		}
		if got := drain(t, p.Stdout()); got != "hello world" {
			t.Fatalf("stdout = %q", got)
		}
	}},
	{name: "Start fails with a deadline error when the command outlives its timeout", needs: hasExec, run: func(t *testing.T, s Subject) {
		p := startProcess(t.Context(), t, s, sandbox.StreamRequest{Cmd: []string{"sleep", "30"}, Timeout: 200 * time.Millisecond})
		start := time.Now()
		_, err := p.Wait()
		wantErr(t, "Wait past the timeout", err, context.DeadlineExceeded)
		if time.Since(start) > 10*time.Second {
			t.Fatalf("the command ran %s past its timeout", time.Since(start))
		}
	}},
	{name: "Start ends the command when ctx is cancelled", needs: hasExec, run: func(t *testing.T, s Subject) {
		ctx, cancel := context.WithCancel(t.Context())
		p := startProcess(ctx, t, s, sandbox.StreamRequest{Cmd: []string{"sleep", "30"}})
		cancel()
		_, err := p.Wait()
		wantErr(t, "Wait after cancel", err, context.Canceled)
	}},
	{name: "Start kills a command that is not reading its stdin when ctx is cancelled and the client has written stdin", needs: hasExec, run: func(t *testing.T, s Subject) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		p := startProcess(ctx, t, s, sandbox.StreamRequest{Cmd: []string{"sh", "-c", "sleep 3137 & wait"}})
		wrote := make(chan struct{})
		go func() {
			defer close(wrote)
			_, _ = p.Stdin().Write(make([]byte, 4<<20))
		}()
		pause(ctx, 200*time.Millisecond)
		start := time.Now()
		_ = p.Close()
		if _, err := p.Wait(); err == nil || time.Since(start) > 10*time.Second {
			t.Fatalf("Wait after Close = %v after %s; want an error at once", err, time.Since(start))
		}
		select {
		case <-wrote:
		case <-ctx.Done():
			t.Fatal("a stdin write stayed blocked after Close")
		}
		waitGone(ctx, t, s, "3137")
	}},
	{name: "Start delivers every byte of output in order to a slow reader and the command exits 0", needs: hasExec, run: func(t *testing.T, s Subject) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		const n = 400000
		var want bytes.Buffer
		for i := 1; i <= n; i++ {
			want.WriteString(strconv.Itoa(i) + "\n")
		}
		p := startProcess(ctx, t, s, sandbox.StreamRequest{Cmd: []string{"seq", "1", strconv.Itoa(n)}})
		var got bytes.Buffer
		buf := make([]byte, 64<<10)
		for i := 0; ; i++ {
			if i == 1 {
				pause(ctx, 500*time.Millisecond)
			}
			k, err := p.Stdout().Read(buf)
			got.Write(buf[:k])
			if err != nil {
				break
			}
		}
		if code, err := p.Wait(); code != 0 || err != nil {
			t.Fatalf("Wait = %d, %v; want 0, nil", code, err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("stdout is %d bytes and differs from the %d bytes written", got.Len(), want.Len())
		}
	}},
	{name: "Start ends a command that floods output to a client that never reads when its timeout passes", needs: hasExec, run: func(t *testing.T, s Subject) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		p := startProcess(ctx, t, s, sandbox.StreamRequest{
			Cmd:     []string{"sh", "-c", "sleep 3138 & while :; do echo xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done"},
			Timeout: 500 * time.Millisecond,
		})
		start := time.Now()
		_, err := p.Wait()
		wantErr(t, "Wait past the timeout of an unread stream", err, context.DeadlineExceeded)
		if time.Since(start) > 15*time.Second {
			t.Fatalf("Wait took %s", time.Since(start))
		}
		waitGone(ctx, t, s, "3138")
	}},
}
