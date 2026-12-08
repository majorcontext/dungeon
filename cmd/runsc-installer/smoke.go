package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func smoke(ctx context.Context, p installPaths, smokeLabel string) error {
	f, err := os.CreateTemp("/host/run", p.smokePattern)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	name := strings.TrimSuffix(filepath.Base(f.Name()), ".json")
	_, err = fmt.Fprintf(f, `{"metadata":{"name":%q,"namespace":"kube-system","uid":%q,"attempt":1},"labels":{%q:"true"},"linux":{"security_context":{"namespace_options":{"network":2}}}}`, name, name, smokeLabel)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	id, err := hostCommand(ctx, "crictl", "-t", "60s", "runp", "--runtime", p.verifyHandler, filepath.Join("/run", filepath.Base(f.Name())))
	if err != nil {
		return err
	}
	_, err = hostCommand(context.WithoutCancel(ctx), "crictl", "-t", "60s", "rmp", "-f", id)
	return err
}
