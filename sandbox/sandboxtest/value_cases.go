package sandboxtest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/majorcontext/dungeon/sandbox"
)

type nilCap struct{ sandbox.SnapshotCap }

var valueCases = []testCase{
	{name: "Secret never appears in formatted output or logs", run: func(t *testing.T, _ Subject) {
		sec := sandbox.Secret("hunter2")
		var logs bytes.Buffer
		slog.New(slog.NewJSONHandler(&logs, nil)).Info("boot", "secret", sec, "spec", sandbox.Spec{Boot: sec}, "task", sandbox.TaskSpec{Boot: sec})
		out := logs.String()
		for _, v := range []any{sec, sandbox.Spec{Boot: sec}, sandbox.TaskSpec{Boot: sec}} {
			enc, _ := json.Marshal(v)
			out += string(enc)
		}
		for _, verb := range []string{"%v", "%s", "%+v", "%#v", "%x", "%q"} {
			out += fmt.Sprintf(verb, sec) + fmt.Sprintf(verb, sandbox.Spec{Boot: sec})
		}
		if bytes.Contains([]byte(out), []byte("hunter2")) || bytes.Contains([]byte(out), []byte("68756e")) || strings.Contains(out, base64.StdEncoding.EncodeToString(sec)) {
			t.Fatalf("a Secret leaked: %s", out)
		}
	}},
	{name: "Volume text round trips and a malformed envelope fails", run: func(t *testing.T, _ Subject) {
		v := sandbox.NewVolume(site, "pvc/one")
		b, err := v.MarshalText()
		var got sandbox.Volume
		if err != nil || string(b) != "site/pvc/one" || got.UnmarshalText(b) != nil || got != v {
			t.Fatalf("round trip of %v: %q, %v, %v", v, b, err, got)
		}
		for _, bad := range []string{"nosite", "/ref", "site/"} {
			if err := got.UnmarshalText([]byte(bad)); err == nil {
				t.Fatalf("UnmarshalText(%q) succeeded", bad)
			}
		}
	}},
	{name: "NewCaps drops a typed nil capability", run: func(t *testing.T, _ Subject) {
		var typed *nilCap
		if c := sandbox.NewCaps(sandbox.Caps{Snapshots: typed}); c.Snapshots != nil {
			t.Fatal("a typed nil read as present")
		}
		if c := sandbox.NewCaps(sandbox.Caps{Snapshots: &nilCap{}}); c.Snapshots == nil {
			t.Fatal("a real capability was dropped")
		}
	}},
}
