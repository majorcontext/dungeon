package fake

import (
	"context"
	"net"

	"github.com/majorcontext/dungeon/sandbox"
)

// AgentHost serves the agent of one sandbox on Driver.AgentPort.
type AgentHost interface {
	Dial(ctx context.Context) (net.Conn, error)
	Stop()
}

func (d *Driver) startAgent(boot sandbox.Secret) AgentHost {
	if d.StartAgent == nil || len(boot) == 0 {
		return nil
	}
	return d.StartAgent(boot)
}
