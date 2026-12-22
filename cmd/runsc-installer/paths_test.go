package main

import "testing"

func TestInstallPathsMatchLiveNodes(t *testing.T) {
	want := installPaths{
		hostDir:           "/host/var/lib/google/example-runsc",
		restartMarker:     "/host/etc/containerd/conf.d/.example-runsc-restart",
		verifiedMarker:    "/host/run/example-runsc-verified",
		quarantinedMarker: "/example-runsc-quarantined",
		runscBinary:       "/var/lib/google/example-runsc/runsc",
		tempPattern:       ".example-runsc-*",
		smokePattern:      "example-runsc-smoke-*.json",
		smokePrefix:       "example-runsc-smoke-",
		verifyHandler:     "example-runsc-verify",
		runscConfig: `binary_name = "/var/lib/google/example-runsc/runsc"
[runsc_config]
  platform = "systrap"
  file-access-mounts = "exclusive"
  dcache = "100000"
  host-uds = "all"
`,
		containerdConfig: `version = 2
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc]
  runtime_type = "/var/lib/google/example-runsc/containerd-shim-runsc-v1"
  runtime_path = "/var/lib/google/example-runsc/containerd-shim-runsc-v1"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "/var/lib/google/example-runsc/runsc.toml"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.example-runsc-verify]
  runtime_type = "/var/lib/google/example-runsc/containerd-shim-runsc-v1"
  runtime_path = "/var/lib/google/example-runsc/containerd-shim-runsc-v1"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.example-runsc-verify.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "/var/lib/google/example-runsc/runsc.toml"
`,
		verifyConfig: `version = 2
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.example-runsc-verify]
  runtime_type = "/var/lib/google/example-runsc/containerd-shim-runsc-v1"
  runtime_path = "/var/lib/google/example-runsc/containerd-shim-runsc-v1"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.example-runsc-verify.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "/var/lib/google/example-runsc/runsc.toml"
`,
	}
	if got := newInstallPaths("example-runsc"); got != want {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}
