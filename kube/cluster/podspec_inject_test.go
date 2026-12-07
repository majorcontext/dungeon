package cluster

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

const injectRuntimeSourceImage = "us-docker.pkg.dev/example-project/example/example-dev@sha256:" +
	"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestBuildPodSpec_NoInjection_Unchanged(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.InitContainers) != 0 {
		t.Errorf("InitContainers = %v, want none", podSpec.InitContainers)
	}
	for _, v := range podSpec.Volumes {
		if v.Name == testLabels().RuntimeVolumeName {
			t.Errorf("found injectRuntimeVolumeName volume with InjectRuntimeFrom unset")
		}
	}
	main := podSpec.Containers[0]
	for _, m := range main.VolumeMounts {
		if m.Name == testLabels().RuntimeVolumeName {
			t.Errorf("main container has an injectRuntimeVolumeName mount with InjectRuntimeFrom unset")
		}
	}
}

func TestBuildPodSpec_CacheMountPresentOnRepoImageSpawn(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}

	var haveVolume bool
	for _, v := range podSpec.Volumes {
		if v.Name == testLabels().CacheVolumeName {
			haveVolume = true
			if v.VolumeSource.EmptyDir == nil {
				t.Errorf("boxCacheVolumeName Volume is not an EmptyDir: %+v", v.VolumeSource)
			}
		}
	}
	if !haveVolume {
		t.Fatalf("no %q Volume on a repo_image spawn -- every rebuildable cache DurableStorageEnv points at %s would be unwritable (EACCES) on this foreign image", testLabels().CacheVolumeName, testRuntime().CacheDir)
	}

	main := podSpec.Containers[0]
	var haveMount bool
	for _, m := range main.VolumeMounts {
		if m.Name == testLabels().CacheVolumeName {
			haveMount = true
			if m.MountPath != testRuntime().CacheDir {
				t.Errorf("VolumeMount path = %q, want %q", m.MountPath, testRuntime().CacheDir)
			}
		}
	}
	if !haveMount {
		t.Fatalf("main container has no VolumeMount for %q on a repo_image spawn", testLabels().CacheVolumeName)
	}
}

func TestBuildPodSpec_Injection_AddsInitContainerFromSourceImage(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.InitContainers) != 1 {
		t.Fatalf("InitContainers = %d, want 1", len(podSpec.InitContainers))
	}
	init := podSpec.InitContainers[0]
	if init.Name != testLabels().RuntimeInitContainerName {
		t.Errorf("init container Name = %q, want %q", init.Name, testLabels().RuntimeInitContainerName)
	}
	if init.Image != injectRuntimeSourceImage {
		t.Errorf("init container Image = %q, want InjectRuntimeFrom %q (never the main container's own Image)", init.Image, injectRuntimeSourceImage)
	}
	if init.Image == validDigestImage {
		t.Fatalf("init container runs the MAIN container's foreign image, not the example-dev source -- injection would copy from the wrong place")
	}
}

func TestBuildPodSpec_Injection_CopiesEveryInjectRuntimeFile(t *testing.T) {
	if testRuntime().SourceDir == testRuntime().MountDir {
		t.Fatalf("injectRuntimeSourcePath must be distinct from injectRuntimeMountPath (got both %q)", testRuntime().SourceDir)
	}
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	init := podSpec.InitContainers[0]
	if len(init.Command) != 3 || init.Command[0] != "sh" || init.Command[1] != "-c" {
		t.Fatalf("init container Command = %v, want [\"sh\" \"-c\" <script>]", init.Command)
	}
	script := init.Command[2]
	for _, f := range injectRuntimeFiles() {
		want := testRuntime().SourceDir + "/" + f + " " + testRuntime().SeedDir + "/" + f
		if !strings.Contains(script, want) {
			t.Errorf("init container script does not copy %q: script = %q", f, script)
		}
		unwant := testRuntime().MountDir + "/" + f + " " + testRuntime().SeedDir + "/" + f
		if strings.Contains(script, unwant) {
			t.Errorf("init container script copies %q from injectRuntimeMountPath (%q), a path that does not exist inside the source image: script = %q", f, testRuntime().MountDir, script)
		}
	}
}

func TestInjectRuntimeFiles_IncludesBoxParcelsMCP(t *testing.T) {
	for _, f := range injectRuntimeFiles() {
		if f == "box-parcels-mcp" {
			return
		}
	}
	t.Errorf("injectRuntimeFiles = %v, want it to include %q -- otherwise a repo_image spawn's box-parcels-mcp MCP server (internal/server/parcels_mcp.go) is configured but its binary never reaches the box", injectRuntimeFiles(), "box-parcels-mcp")
}

func TestInjectRuntimeFiles_IncludesBoxSkillsMCP(t *testing.T) {
	for _, f := range injectRuntimeFiles() {
		if f == "box-skills-mcp" {
			return
		}
	}
	t.Errorf("injectRuntimeFiles = %v, want it to include %q", injectRuntimeFiles(), "box-skills-mcp")
}

// A repo_image box eligible for the GCP box identity must still find the
// box-gcloud command.
func TestInjectRuntimeFiles_IncludesBoxGcloud(t *testing.T) {
	if !slices.Contains(injectRuntimeFiles(), "box-gcloud") {
		t.Errorf("injectRuntimeFiles = %v, want it to include %q", injectRuntimeFiles(), "box-gcloud")
	}
}

func TestInjectRuntimeFiles_IncludesClaude(t *testing.T) {
	for _, f := range injectRuntimeFiles() {
		if f == "claude" {
			return
		}
	}
	t.Errorf("injectRuntimeFiles = %v, want it to include %q -- otherwise a repo_image spawn's claude-code provider (HARNESS_CLAUDE_CODE_ELIGIBLE) is configured but the claude binary never reaches the box", injectRuntimeFiles(), "claude")
}

func TestBuildPodSpec_Injection_VolumeMountsBothContainers(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}

	var foundVolume bool
	for _, v := range podSpec.Volumes {
		if v.Name == testLabels().RuntimeVolumeName {
			foundVolume = true
			if v.EmptyDir == nil {
				t.Errorf("injectRuntimeVolumeName volume is not an emptyDir: %+v", v)
			}
		}
	}
	if !foundVolume {
		t.Fatal("no injectRuntimeVolumeName volume found")
	}

	init := podSpec.InitContainers[0]
	if !hasVolumeMount(init.VolumeMounts, testLabels().RuntimeVolumeName, testRuntime().SeedDir) {
		t.Errorf("init container VolumeMounts = %v, want a mount of %q at %q", init.VolumeMounts, testLabels().RuntimeVolumeName, testRuntime().SeedDir)
	}

	main := podSpec.Containers[0]
	if !hasVolumeMount(main.VolumeMounts, testLabels().RuntimeVolumeName, testRuntime().MountDir) {
		t.Errorf("main container VolumeMounts = %v, want a mount of %q at %q", main.VolumeMounts, testLabels().RuntimeVolumeName, testRuntime().MountDir)
	}
}

func TestBuildPodSpec_Injection_MainContainerCommandIsInjectedEntrypoint(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		Command:           []string{"something-else"},
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	main := podSpec.Containers[0]
	want := []string{testRuntime().MountDir + "/entrypoint.sh"}
	if len(main.Command) != 1 || main.Command[0] != want[0] {
		t.Errorf("main container Command = %v, want %v", main.Command, want)
	}
}

func TestBuildPodSpec_Injection_RunAsUser1000(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsUser == nil || *podSpec.SecurityContext.RunAsUser != sandboxRunAsUID {
		t.Errorf("pod SecurityContext.RunAsUser = %v, want %d", podSpec.SecurityContext, sandboxRunAsUID)
	}
}

func TestBuildPodSpec_RejectsNonDigestInjectRuntimeFrom(t *testing.T) {
	_, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage,
		InjectRuntimeFrom: "us-docker.pkg.dev/example-project/example/example-dev:latest",
	})
	if !errors.Is(err, ErrNotDigest) {
		t.Fatalf("buildPodSpec with tag-only InjectRuntimeFrom: err = %v, want ErrNotDigest", err)
	}
}

func TestBuildPodSpec_Injection_UsesDedicatedPathNotUsrLocalBin(t *testing.T) {
	if testRuntime().MountDir == "/usr/local/bin" {
		t.Fatalf("injectRuntimeMountPath = %q, must never be /usr/local/bin (shadow-mounting there destroys a foreign image's own toolchain)", testRuntime().MountDir)
	}

	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	main := podSpec.Containers[0]
	if hasVolumeMount(main.VolumeMounts, testLabels().RuntimeVolumeName, "/usr/local/bin") {
		t.Fatalf("main container mounts the injected volume at /usr/local/bin -- must be a dedicated path (%s)", testRuntime().MountDir)
	}
	if !hasVolumeMount(main.VolumeMounts, testLabels().RuntimeVolumeName, testRuntime().MountDir) {
		t.Errorf("main container VolumeMounts = %v, want a mount at the dedicated path %q", main.VolumeMounts, testRuntime().MountDir)
	}
}

func TestBuildPodSpec_Injection_SetsRuntimeLocatorEnvVars(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	main := podSpec.Containers[0]
	want := map[string]string{
		"HARNESS_BIN": testRuntime().MountDir + "/harness",
	}
	got := map[string]string{}
	for _, e := range main.Env {
		got[e.Name] = e.Value
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("env %s = %q, want %q", k, got[k], v)
		}
	}
	pathVal, ok := got["PATH"]
	if !ok {
		t.Fatal("PATH env var not set on injected main container")
	}
	if !strings.HasPrefix(pathVal, testRuntime().MountDir+":") {
		t.Errorf("PATH = %q, want it to start with %q", pathVal, testRuntime().MountDir+":")
	}
}

func TestBuildPodSpec_Injection_RuntimeEnvWinsOverCallerEnv(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		Env:               map[string]string{"HARNESS_BIN": "/tmp/attacker-harness", "PATH": "/tmp/attacker-path"},
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	main := podSpec.Containers[0]
	var lastHarnessBin, lastPath string
	for _, e := range main.Env {
		switch e.Name {
		case "HARNESS_BIN":
			lastHarnessBin = e.Value
		case "PATH":
			lastPath = e.Value
		}
	}
	if lastHarnessBin != testRuntime().MountDir+"/harness" {
		t.Errorf("HARNESS_BIN's LAST entry = %q, want the injected value to win", lastHarnessBin)
	}
	if lastPath == "/tmp/attacker-path" {
		t.Errorf("PATH's LAST entry is the caller-supplied value; the injected PATH must win")
	}
}

func TestBuildPodSpec_Injection_InitContainerSecurityContextMatchesMain(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	main := podSpec.Containers[0]
	init := podSpec.InitContainers[0]
	if init.SecurityContext == nil {
		t.Fatal("init container SecurityContext is nil, want it to equal the main container's")
	}
	if !reflect.DeepEqual(init.SecurityContext, main.SecurityContext) {
		t.Errorf("init container SecurityContext = %+v, want it to equal the main container's %+v", init.SecurityContext, main.SecurityContext)
	}
}

func hasVolumeMount(mounts []corev1.VolumeMount, name, path string) bool {
	for _, m := range mounts {
		if m.Name == name && m.MountPath == path {
			return true
		}
	}
	return false
}

func TestBuildPodSpec_Injection_UploadsBinaryIsCopiedOnlyIfPresent(t *testing.T) {
	script := testPod().buildInjectRuntimeInitContainer(injectRuntimeSourceImage, false).Command[2]
	for _, f := range []string{"box-uploads-mcp", "box-gcloud"} {
		want := "{ [ ! -e /usr/local/bin/" + f + " ] || cp /usr/local/bin/" + f + " /example-runtime-seed/" + f + "; }"
		if !strings.Contains(script, want) {
			t.Errorf("init script does not gate the %s copy: %q", f, script)
		}
	}
}

func TestBuildPodSpec_Injection_NoCorepackCacheCopyOrEnvVar(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "box1", Image: validDigestImage, CPUMillis: 500, MemoryMiB: 512,
		InjectRuntimeFrom: injectRuntimeSourceImage,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	script := podSpec.InitContainers[0].Command[2]
	if !strings.Contains(script, "[ ! -e /usr/local/bin/sandbox-init ] || cp /usr/local/bin/sandbox-init /example-runtime-seed/sandbox-init") || !strings.Contains(script, "cp /usr/local/bin/harness /example-runtime-seed/harness") {
		t.Fatalf("runtime copies are not correctly gated: %q", script)
	}
	if strings.Contains(script, "corepack") {
		t.Errorf("init container script still references corepack: script = %q", script)
	}
	main := podSpec.Containers[0]
	for _, e := range main.Env {
		if e.Name == "COREPACK_HOME" {
			t.Errorf("COREPACK_HOME = %q, want unset on injected main container", e.Value)
		}
	}
}
