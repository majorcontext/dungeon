package main

import "testing"

func TestInstallPathsMatchLiveNodes(t *testing.T) {
	want := installPaths{
		hostDir:       "/host/var/lib/google/boxes-runsc",
		restartMarker: "/host/etc/containerd/conf.d/.boxes-runsc-restart",
		runscBinary:   "/var/lib/google/boxes-runsc/runsc",
		tempPattern:   ".boxes-runsc-*",
		smokePattern:  "boxes-runsc-smoke-*.json",
		smokePrefix:   "boxes-runsc-smoke-",
		runscConfig: `binary_name = "/var/lib/google/boxes-runsc/runsc"
[runsc_config]
  platform = "systrap"
  file-access-mounts = "exclusive"
  dcache = "100000"
  host-uds = "all"
`,
		containerdConfig: `version = 2
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc]
  runtime_type = "io.containerd.runsc.v1"
  runtime_path = "/var/lib/google/boxes-runsc/containerd-shim-runsc-v1"
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "/var/lib/google/boxes-runsc/runsc.toml"
`,
	}
	if got := newInstallPaths("boxes-runsc"); got != want {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}
