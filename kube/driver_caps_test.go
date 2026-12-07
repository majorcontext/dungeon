package kube

import (
	"testing"

	"github.com/majorcontext/dungeon/kube/kubetest"
)

func TestCapsAdvertisesSealerOnlyWhenTheAgentServesIt(t *testing.T) {
	for _, tc := range []struct {
		name       string
		port       int
		sealed     bool
		wantSealer bool
	}{
		{"agent without sealed files", 4097, false, false},
		{"agent with sealed files", 4097, true, true},
		{"sealed files without an agent", 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &Driver{Client: kubetest.New(t).Client, Site: "s", AgentPort: tc.port, AgentSealed: tc.sealed}
			if got := d.Caps().Sealer != nil; got != tc.wantSealer {
				t.Fatalf("Caps().Sealer present = %v, want %v", got, tc.wantSealer)
			}
		})
	}
}
