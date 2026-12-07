package cluster

import (
	"testing"
)

func testGoldenPoolSpec() GoldenPoolSpec {
	return GoldenPoolSpec{
		Name:             "example-goldenpool-frontend-arm64",
		Image:            validDigestImage,
		SnapshotName:     "golden-frontend-arm64-gen5",
		DiskSizeGiB:      20,
		DiskStorageClass: "hyperdisk-balanced",
		Replicas:         3,
		CPUMillis:        2000,
		MemoryMiB:        16384,
	}
}

func TestGoldenPoolBoxSpec_ParksViaBoxWarm(t *testing.T) {
	spec := testGoldenPoolSpec()
	podSpec, err := testPod().buildPodSpec(testLabels().goldenPoolBoxSpec(spec))
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}

	container := podSpec.Containers[0]
	var boxWarm string
	for _, ev := range container.Env {
		if ev.Name == "BOX_WARM" {
			boxWarm = ev.Value
		}
	}
	if boxWarm != "1" {
		t.Errorf("container env BOX_WARM = %q, want \"1\" -- without it the standby runs the cold entrypoint and crash-loops trying to check out its repo", boxWarm)
	}
}

func TestGoldenPoolBoxSpec_NoReadinessProbe(t *testing.T) {
	spec := testGoldenPoolSpec()
	podSpec, err := testPod().buildPodSpec(testLabels().goldenPoolBoxSpec(spec))
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}

	if got := podSpec.Containers[0].ReadinessProbe; got != nil {
		t.Errorf("ReadinessProbe = %#v, want nil", got)
	}
}

func TestGoldenPoolBoxSpec_LeavesZoneCoverageRequiredFalse(t *testing.T) {
	spec := testGoldenPoolSpec()
	boxSpec := testLabels().goldenPoolBoxSpec(spec)
	if boxSpec.WarmPoolZoneCoverageRequired {
		t.Errorf("testLabels().goldenPoolBoxSpec(...).WarmPoolZoneCoverageRequired = true, want false")
	}
}

func TestGoldenPoolBoxSpec_MergesSpecEnvWithBoxWarmAlwaysWinning(t *testing.T) {
	spec := testGoldenPoolSpec()
	spec.Env = map[string]string{
		"BOX_WORKDIR": "/data/work",
		"HOME":        "/data/home/dev",
		"BOX_WARM":    "should-never-survive-the-merge",
	}

	podSpec, err := testPod().buildPodSpec(testLabels().goldenPoolBoxSpec(spec))
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}

	got := map[string]string{}
	for _, ev := range podSpec.Containers[0].Env {
		got[ev.Name] = ev.Value
	}
	if got["BOX_WORKDIR"] != "/data/work" {
		t.Errorf("container env BOX_WORKDIR = %q, want %q -- spec.Env must reach the template", got["BOX_WORKDIR"], "/data/work")
	}
	if got["HOME"] != "/data/home/dev" {
		t.Errorf("container env HOME = %q, want %q -- spec.Env must reach the template", got["HOME"], "/data/home/dev")
	}
	if got["BOX_WARM"] != "1" {
		t.Errorf("container env BOX_WARM = %q, want \"1\" -- BOX_WARM must always win over a caller-supplied spec.Env entry", got["BOX_WARM"])
	}
}

func TestGoldenPoolTemplateName_MatchesTemplateSuffix(t *testing.T) {
	poolName := "example-goldenpool-example-frontend-arm64-us-central1"
	if got, want := GoldenPoolTemplateName(poolName), templateName(poolName); got != want {
		t.Errorf("GoldenPoolTemplateName(%q) = %q, want %q (templateName's own value)", poolName, got, want)
	}
}

func TestGoldenPoolBoxSpec_JJPoolKeepsTheDataVolumeOfItsSpec(t *testing.T) {
	spec := testGoldenPoolSpec()
	spec.Workspace, spec.DataSizeLimitMiB, spec.DataCSIDriver = &WorkspaceMount{}, 51200, "scratch.example.com"
	if bs := testLabels().goldenPoolBoxSpec(spec); bs.DataSizeLimitMiB != 51200 || bs.DataCSIDriver != "scratch.example.com" {
		t.Errorf("box spec data %d MiB on %q; want 51200 MiB on scratch.example.com", bs.DataSizeLimitMiB, bs.DataCSIDriver)
	}
}
