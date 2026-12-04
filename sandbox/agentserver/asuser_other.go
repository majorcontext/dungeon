//go:build !linux

package agentserver

func runAsBoxUser(_ int, fn func() error) error {
	return fn()
}
