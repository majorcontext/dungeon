//go:build !linux && !darwin

package agentserver

import (
	"errors"
	"os"
)

func openPTY() (*os.File, *os.File, error) {
	return nil, nil, errors.New("agentserver: pty needs linux")
}
