package cluster

import (
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestIsDigestPinned(t *testing.T) {
	tests := []struct {
		name  string
		image string
		want  bool
	}{
		{"digest only", "repo/image@sha256:" + hex64, true},
		{"tag plus digest", "repo/image:latest@sha256:" + hex64, true},
		{"bare tag, no digest", "repo/image:latest", false},
		{"bare reference, no tag or digest", "repo/image", false},
		{"digest too short", "repo/image@sha256:abcd", false},
		{"no algorithm before colon", "repo/image@" + hex64, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isDigestPinned(tt.image); got != tt.want {
				t.Errorf("isDigestPinned(%q) = %v, want %v", tt.image, got, tt.want)
			}
		})
	}
}

const hex64 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestBuildPodSpec_RejectsNonDigestImage(t *testing.T) {
	_, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: "repo/image:latest"})
	if !errors.Is(err, ErrNotDigest) {
		t.Fatalf("buildPodSpec with tag-only image: err = %v, want ErrNotDigest", err)
	}
}

func TestBuildPodSpec_SandboxRequirements(t *testing.T) {
	spec := BoxSpec{
		Name:      "box1",
		Image:     validDigestImage,
		CPUMillis: 500,
		MemoryMiB: 512,
		Ports:     []int{8080},
	}
	podSpec, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.Containers) != 1 {
		t.Fatalf("buildPodSpec: got %d containers, want 1", len(podSpec.Containers))
	}
	container := podSpec.Containers[0]

	tests := []struct {
		name  string
		check func(t *testing.T)
	}{
		{
			name: "the node default runtime runs without a runtime class",
			check: func(t *testing.T) {
				if podSpec.RuntimeClassName != nil {
					t.Errorf("RuntimeClassName = %v, want nil", *podSpec.RuntimeClassName)
				}
			},
		},
		{
			name: "automountServiceAccountToken is false",
			check: func(t *testing.T) {
				if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
					t.Errorf("AutomountServiceAccountToken = %v, want *false", podSpec.AutomountServiceAccountToken)
				}
			},
		},
		{
			name: "pod securityContext runs as non-root",
			check: func(t *testing.T) {
				if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsNonRoot == nil || !*podSpec.SecurityContext.RunAsNonRoot {
					t.Errorf("pod SecurityContext.RunAsNonRoot = %v, want *true", podSpec.SecurityContext)
				}
			},
		},
		{
			name: "container securityContext runs as non-root",
			check: func(t *testing.T) {
				if container.SecurityContext == nil || container.SecurityContext.RunAsNonRoot == nil || !*container.SecurityContext.RunAsNonRoot {
					t.Errorf("container SecurityContext.RunAsNonRoot = %v, want *true", container.SecurityContext)
				}
			},
		},
		{
			name: "container securityContext pins numeric RunAsUser",
			check: func(t *testing.T) {
				if container.SecurityContext == nil || container.SecurityContext.RunAsUser == nil {
					t.Fatalf("container SecurityContext.RunAsUser is nil, want %d", sandboxRunAsUID)
				}
				if *container.SecurityContext.RunAsUser != sandboxRunAsUID {
					t.Errorf("container SecurityContext.RunAsUser = %d, want %d", *container.SecurityContext.RunAsUser, sandboxRunAsUID)
				}
			},
		},
		{
			name: "pod securityContext pins numeric RunAsUser",
			check: func(t *testing.T) {
				if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsUser == nil {
					t.Fatalf("pod SecurityContext.RunAsUser is nil, want %d", sandboxRunAsUID)
				}
				if *podSpec.SecurityContext.RunAsUser != sandboxRunAsUID {
					t.Errorf("pod SecurityContext.RunAsUser = %d, want %d", *podSpec.SecurityContext.RunAsUser, sandboxRunAsUID)
				}
			},
		},
		{
			name: "container drops ALL capabilities",
			check: func(t *testing.T) {
				if container.SecurityContext == nil || container.SecurityContext.Capabilities == nil {
					t.Fatalf("container SecurityContext.Capabilities is nil")
				}
				drop := container.SecurityContext.Capabilities.Drop
				if len(drop) != 1 || drop[0] != "ALL" {
					t.Errorf("Capabilities.Drop = %v, want [\"ALL\"]", drop)
				}
			},
		},
		{
			name: "container resource requests are set",
			check: func(t *testing.T) {
				if container.Resources.Requests.Cpu().IsZero() {
					t.Errorf("Resources.Requests[cpu] is zero")
				}
				if container.Resources.Requests.Memory().IsZero() {
					t.Errorf("Resources.Requests[memory] is zero")
				}
			},
		},
		{
			name: "container resource limits are set",
			check: func(t *testing.T) {
				if container.Resources.Limits.Cpu().IsZero() {
					t.Errorf("Resources.Limits[cpu] is zero")
				}
				if container.Resources.Limits.Memory().IsZero() {
					t.Errorf("Resources.Limits[memory] is zero")
				}
			},
		},
		{
			name: "nodeSelector is the architecture only and nothing tolerates a node taint",
			check: func(t *testing.T) {
				if len(podSpec.NodeSelector) != 1 || podSpec.NodeSelector[archNodeSelectorKey] != ArchAmd64 || len(podSpec.Tolerations) != 0 {
					t.Errorf("NodeSelector = %v, Tolerations = %v, want only %s=%s", podSpec.NodeSelector, podSpec.Tolerations, archNodeSelectorKey, ArchAmd64)
				}
			},
		},
		{
			name: "declared ports become containerPorts",
			check: func(t *testing.T) {
				if len(container.Ports) != 1 || container.Ports[0].ContainerPort != 8080 {
					t.Errorf("container.Ports = %+v, want [{ContainerPort:8080}]", container.Ports)
				}
			},
		},
		{
			name: "container disallows privilege escalation",
			check: func(t *testing.T) {
				if container.SecurityContext == nil || container.SecurityContext.AllowPrivilegeEscalation == nil || *container.SecurityContext.AllowPrivilegeEscalation {
					t.Errorf("AllowPrivilegeEscalation = %v, want *false", container.SecurityContext.AllowPrivilegeEscalation)
				}
			},
		},
		{
			name: "container uses the RuntimeDefault seccomp profile",
			check: func(t *testing.T) {
				if container.SecurityContext == nil || container.SecurityContext.SeccompProfile == nil || container.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
					t.Errorf("SeccompProfile = %v, want Type=RuntimeDefault", container.SecurityContext.SeccompProfile)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestBuildPodSpec_DefaultBoxSizeRequests(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name:      "box1",
		Image:     validDigestImage,
		CPUMillis: 7000,
		MemoryMiB: 24576,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	container := podSpec.Containers[0]
	wantCPU := resource.NewMilliQuantity(7000, resource.DecimalSI)
	wantMem := resource.NewQuantity(24576*1024*1024, resource.BinarySI)
	if container.Resources.Requests.Cpu().Cmp(*wantCPU) != 0 {
		t.Errorf("Resources.Requests[cpu] = %s, want %s", container.Resources.Requests.Cpu(), wantCPU)
	}
	if container.Resources.Requests.Memory().Cmp(*wantMem) != 0 {
		t.Errorf("Resources.Requests[memory] = %s, want %s", container.Resources.Requests.Memory(), wantMem)
	}
	if container.Resources.Limits.Cpu().Cmp(*wantCPU) != 0 {
		t.Errorf("Resources.Limits[cpu] = %s, want %s", container.Resources.Limits.Cpu(), wantCPU)
	}
	if container.Resources.Limits.Memory().Cmp(*wantMem) != 0 {
		t.Errorf("Resources.Limits[memory] = %s, want %s", container.Resources.Limits.Memory(), wantMem)
	}
}

func TestBuildPodSpec_EnvIsSortedByKey(t *testing.T) {
	spec := BoxSpec{
		Name:  "box1",
		Image: validDigestImage,
		Env:   map[string]string{"ZED": "1", "ALPHA": "2", "MID": "3"},
	}
	podSpec, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	got := podSpec.Containers[0].Env
	want := []string{"ALPHA", "MID", "ZED"}
	if len(got) != len(want) {
		t.Fatalf("Env = %+v, want %d entries", got, len(want))
	}
	for i, name := range want {
		if got[i].Name != name {
			t.Errorf("Env[%d].Name = %q, want %q", i, got[i].Name, name)
		}
	}
}

func TestBuildPodSpec_DiskMount(t *testing.T) {
	spec := BoxSpec{
		Name:      "box1",
		Image:     validDigestImage,
		DiskRef:   "box1",
		MountPath: "/home/agent",
	}
	podSpec, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.Volumes) != 3 || podSpec.Volumes[0].PersistentVolumeClaim == nil || podSpec.Volumes[0].PersistentVolumeClaim.ClaimName != "box1" {
		t.Fatalf("Volumes = %+v, want the PVC volume claiming %q plus the run-dir and cache emptyDirs", podSpec.Volumes, "box1")
	}
	mounts := podSpec.Containers[0].VolumeMounts
	if len(mounts) != 3 || mounts[0].MountPath != "/home/agent" || mounts[1].MountPath != testRuntime().RunDir || mounts[2].MountPath != testRuntime().CacheDir {
		t.Fatalf("VolumeMounts = %+v, want the disk mount at %q plus the run-dir and cache mounts", mounts, "/home/agent")
	}
}

func TestBuildPodSpec_NoDiskMeansNoVolume(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.Volumes) != 2 || podSpec.Volumes[0].VolumeSource.EmptyDir == nil || podSpec.Volumes[0].Name != testLabels().RunDirVolumeName {
		t.Errorf("Volumes = %+v, want only the run-dir and cache emptyDirs (no disk volume)", podSpec.Volumes)
	}
	mounts := podSpec.Containers[0].VolumeMounts
	if len(mounts) != 2 || mounts[0].MountPath != testRuntime().RunDir || mounts[1].MountPath != testRuntime().CacheDir {
		t.Errorf("VolumeMounts = %+v, want only the run-dir and cache mounts (no disk mount)", mounts)
	}
}

func TestBuildPodSpec_DisklessDataVolume(t *testing.T) {
	sizeLimit := resource.MustParse("50Gi")
	cases := map[string]struct {
		driver string
		want   corev1.VolumeSource
	}{
		"emptyDir":    {"", corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &sizeLimit}}},
		"scratch CSI": {"scratch.example.com", corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{Driver: "scratch.example.com", VolumeAttributes: map[string]string{"sizeMiB": "51200"}}}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, MountPath: "/data", DataSizeLimitMiB: 51200, DataCSIDriver: tc.driver})
			if err != nil {
				t.Fatalf("buildPodSpec: %v", err)
			}
			if v := podSpec.Volumes[0]; v.Name != diskVolumeName || !equality.Semantic.DeepEqual(v.VolumeSource, tc.want) {
				t.Fatalf("Volumes[0] = %+v, want %q with %+v", v, diskVolumeName, tc.want)
			}
			if m := podSpec.Containers[0].VolumeMounts[0]; m.Name != diskVolumeName || m.MountPath != "/data" {
				t.Fatalf("VolumeMounts[0] = %+v, want %q at /data", m, diskVolumeName)
			}
			req, lim := podSpec.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage], podSpec.Containers[0].Resources.Limits[corev1.ResourceEphemeralStorage]
			if req.String() != "58Gi" || lim.String() != "58Gi" {
				t.Fatalf("ephemeral-storage request %s, limit %s; want 58Gi each, so the scheduler still reserves the data size", req.String(), lim.String())
			}
		})
	}
}

func TestBuildPodSpec_WarmDiskMount(t *testing.T) {
	spec := BoxSpec{
		Name:                 "example-warmpool-default",
		Image:                validDigestImage,
		WarmDiskSizeGiB:      50,
		WarmDiskStorageClass: "example-hyperdisk-balanced",
	}
	podSpec, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.Volumes) != 3 {
		t.Fatalf("Volumes = %+v, want 3 (warm disk plus the run-dir and cache emptyDirs)", podSpec.Volumes)
	}
	vol := podSpec.Volumes[0]
	if vol.Name != warmDiskVolumeName {
		t.Fatalf("Volumes[0].Name = %q, want %q", vol.Name, warmDiskVolumeName)
	}
	if vol.PersistentVolumeClaim != nil {
		t.Fatalf("Volumes[0].PersistentVolumeClaim = %+v, want nil -- must be an Ephemeral volume, not a literal DiskRef claim (a shared warm-pool template cannot use one PVC name for N replicas)", vol.PersistentVolumeClaim)
	}
	if vol.Ephemeral == nil || vol.Ephemeral.VolumeClaimTemplate == nil {
		t.Fatalf("Volumes[0].Ephemeral = %+v, want a populated VolumeClaimTemplate", vol.Ephemeral)
	}
	pvcSpec := vol.Ephemeral.VolumeClaimTemplate.Spec
	if pvcSpec.StorageClassName == nil || *pvcSpec.StorageClassName != "example-hyperdisk-balanced" {
		t.Errorf("StorageClassName = %v, want %q", pvcSpec.StorageClassName, "example-hyperdisk-balanced")
	}
	gotSize := pvcSpec.Resources.Requests[corev1.ResourceStorage]
	if gotSize.Cmp(*mustQuantity(t, "50Gi")) != 0 {
		t.Errorf("requested storage = %v, want 50Gi", gotSize.String())
	}

	mounts := podSpec.Containers[0].VolumeMounts
	if len(mounts) != 3 || mounts[0].Name != warmDiskVolumeName || mounts[0].MountPath != warmDiskMountPath {
		t.Fatalf("VolumeMounts = %+v, want the warm-disk mount at %q plus the run-dir and cache mounts", mounts, warmDiskMountPath)
	}
}

func TestBuildPodSpec_NoWarmDiskMeansNoVolume(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "example-warmpool-default", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.Volumes) != 2 || podSpec.Volumes[0].VolumeSource.EmptyDir == nil || podSpec.Volumes[0].Name != testLabels().RunDirVolumeName {
		t.Errorf("Volumes = %+v, want only the run-dir and cache emptyDirs (no warm-disk volume)", podSpec.Volumes)
	}
	mounts := podSpec.Containers[0].VolumeMounts
	if len(mounts) != 2 || mounts[0].MountPath != testRuntime().RunDir || mounts[1].MountPath != testRuntime().CacheDir {
		t.Errorf("VolumeMounts = %+v, want only the run-dir and cache mounts (no warm-disk mount)", mounts)
	}
}

// TestBuildPodSpec_EphemeralStorageLimit pins the container ephemeral-storage
// request AND limit.
func TestBuildPodSpec_EphemeralStorageLimit(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name:      "box1",
		Image:     validDigestImage,
		CPUMillis: 2000,
		MemoryMiB: 16384,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	c := podSpec.Containers[0]

	lim, ok := c.Resources.Limits[corev1.ResourceEphemeralStorage]
	if !ok {
		t.Fatalf("Resources.Limits has no ephemeral-storage entry; the Autopilot 1Gi default evicts a box mid-install")
	}
	if got := lim.String(); got != wantEphemeral {
		t.Errorf("Resources.Limits[ephemeral-storage] = %s, want %s", got, wantEphemeral)
	}
	req, ok := c.Resources.Requests[corev1.ResourceEphemeralStorage]
	if !ok {
		t.Fatalf("Resources.Requests has no ephemeral-storage entry")
	}
	if got := req.String(); got != wantEphemeral {
		t.Errorf("Resources.Requests[ephemeral-storage] = %s, want %s", got, wantEphemeral)
	}
}

const wantEphemeral = "8Gi"

func TestBuildPVC(t *testing.T) {
	pvc := buildPVC("box1", testNamespace, "", 20)
	if pvc.Name != "box1" {
		t.Errorf("Name = %q, want box1", pvc.Name)
	}
	if pvc.Namespace != testNamespace {
		t.Errorf("Namespace = %q, want %q", pvc.Namespace, testNamespace)
	}
	got := pvc.Spec.Resources.Requests.Storage()
	if got == nil || got.Value() != 20*1024*1024*1024 {
		t.Errorf("storage request = %v, want 20Gi", got)
	}
}

func TestBuildPodSpec_CommandOverride(t *testing.T) {
	spec := BoxSpec{
		Name:    "box1",
		Image:   validDigestImage,
		Command: []string{"/bin/sh", "-c", "while true; do sleep 3600; done"},
	}
	podSpec, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	got := podSpec.Containers[0].Command
	want := []string{"/bin/sh", "-c", "while true; do sleep 3600; done"}
	if len(got) != len(want) {
		t.Fatalf("Command = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("Command[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestBuildPodSpec_NoCommandMeansImageDefault(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.Containers[0].Command != nil {
		t.Errorf("Command = %v, want nil (use image default)", podSpec.Containers[0].Command)
	}
}

func TestBuildPodSpec_FSGroupAllowsNonRootVolumeWrites(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.FSGroup == nil {
		t.Fatalf("SecurityContext.FSGroup is nil, want a non-nil group ID so a mounted volume is group-writable by the non-root container")
	}
}

func TestBuildPodSpec_FSGroupChangePolicy_OnRootMismatch(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.FSGroupChangePolicy == nil {
		t.Fatalf("SecurityContext.FSGroupChangePolicy is nil, want %q", corev1.FSGroupChangeOnRootMismatch)
	}
	if got := *podSpec.SecurityContext.FSGroupChangePolicy; got != corev1.FSGroupChangeOnRootMismatch {
		t.Errorf("FSGroupChangePolicy = %q, want %q", got, corev1.FSGroupChangeOnRootMismatch)
	}
}

func TestBuildPodSpec_RestrictedPodSecurityFields(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	sc := podSpec.Containers[0].SecurityContext
	if sc == nil {
		t.Fatalf("container SecurityContext is nil")
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Errorf("AllowPrivilegeEscalation = %v, want *false", sc.AllowPrivilegeEscalation)
	}
	if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("SeccompProfile = %v, want Type=RuntimeDefault", sc.SeccompProfile)
	}
}

func TestBuildPodSpec_ReadinessProbe(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, Readiness: testReadiness()})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	probe := podSpec.Containers[0].ReadinessProbe
	if probe == nil {
		t.Fatal("ReadinessProbe is nil, want an HTTP probe against harness serve's health endpoint")
	}
	if probe.HTTPGet == nil {
		t.Fatalf("ReadinessProbe.HTTPGet is nil, want an httpGet probe")
	}
	if probe.HTTPGet.Path != "/health" {
		t.Errorf("ReadinessProbe.HTTPGet.Path = %q, want \"/health\"", probe.HTTPGet.Path)
	}
	if probe.HTTPGet.Port.IntValue() != 4096 {
		t.Errorf("ReadinessProbe.HTTPGet.Port = %v, want 4096", probe.HTTPGet.Port)
	}
	if probe.PeriodSeconds <= 0 {
		t.Errorf("PeriodSeconds = %d, want > 0", probe.PeriodSeconds)
	}
	if probe.FailureThreshold <= 0 {
		t.Errorf("FailureThreshold = %d, want > 0", probe.FailureThreshold)
	}
}

func TestBuildPodSpec_NoReadOnlyRootFilesystem(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	sc := podSpec.Containers[0].SecurityContext
	if sc.ReadOnlyRootFilesystem != nil {
		t.Errorf("ReadOnlyRootFilesystem = %v, want nil (out of scope: box images write to their own filesystem)", *sc.ReadOnlyRootFilesystem)
	}
}

func TestBuildPodSpec_PriorityClassName(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, PriorityClassName: "example-box-high"})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.PriorityClassName != "example-box-high" {
		t.Errorf("PriorityClassName = %q, want %q", podSpec.PriorityClassName, "example-box-high")
	}
	if podSpec.PreemptionPolicy != nil {
		t.Errorf("PreemptionPolicy = %v, want nil (never \"Never\" -- that would disable preemption)", *podSpec.PreemptionPolicy)
	}
}

func TestBuildPodSpec_NoPriorityClassNameByDefault(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.PriorityClassName != "" {
		t.Errorf("PriorityClassName = %q, want empty", podSpec.PriorityClassName)
	}
}

// TestBuildPodSpec_TerminationGracePeriodPerPodKind pins the grace period of
// each pod kind.
func TestBuildPodSpec_TerminationGracePeriodPerPodKind(t *testing.T) {
	tests := []struct {
		name string
		spec BoxSpec
		want int64
	}{
		{"cold or wake box", BoxSpec{Name: "box1", Image: validDigestImage}, boxPodTerminationGracePeriodSeconds},
		{"golden replica", testLabels().goldenPoolBoxSpec(GoldenPoolSpec{Name: "golden1", Image: validDigestImage}), boxPodTerminationGracePeriodSeconds},
		{"warm placeholder", testLabels().warmPoolBoxSpec(WarmPoolSpec{Name: "warm1", Image: validDigestImage}), warmPodTerminationGracePeriodSeconds},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			podSpec, err := testPod().buildPodSpec(tt.spec)
			if err != nil {
				t.Fatalf("buildPodSpec: %v", err)
			}
			if podSpec.TerminationGracePeriodSeconds == nil {
				t.Fatalf("TerminationGracePeriodSeconds = nil, want %d", tt.want)
			}
			if got := *podSpec.TerminationGracePeriodSeconds; got != tt.want {
				t.Errorf("TerminationGracePeriodSeconds = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestBuildPodSpec_NoTopologySpreadByDefault(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.TopologySpreadConstraints != nil {
		t.Errorf("TopologySpreadConstraints = %+v, want nil for a real box", podSpec.TopologySpreadConstraints)
	}
	if podSpec.Affinity != nil {
		t.Errorf("Affinity = %+v, want nil for a real box", podSpec.Affinity)
	}
}

func TestBuildPodSpec_WarmPoolTopologySpread_AddsZoneAndHostnameSpread(t *testing.T) {
	podLabels := map[string]string{testLabels().WarmPoolLabelKey: "example-warmpool-default"}
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "warm1", Image: validDigestImage, PodLabels: podLabels,
		WarmPoolTopologySpread: true,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if len(podSpec.TopologySpreadConstraints) != 2 {
		t.Fatalf("TopologySpreadConstraints = %+v, want exactly 2 (zone + hostname)", podSpec.TopologySpreadConstraints)
	}
	byKey := map[string]corev1.TopologySpreadConstraint{}
	for _, c := range podSpec.TopologySpreadConstraints {
		byKey[c.TopologyKey] = c
	}
	for _, key := range []string{topologyZoneLabelKey, topologyHostnameLabelKey} {
		c, ok := byKey[key]
		if !ok {
			t.Fatalf("no topologySpreadConstraint on %q; got %+v", key, podSpec.TopologySpreadConstraints)
		}
		if c.MaxSkew != 1 {
			t.Errorf("[%s] MaxSkew = %d, want 1", key, c.MaxSkew)
		}
		if c.WhenUnsatisfiable != corev1.ScheduleAnyway {
			t.Errorf("[%s] WhenUnsatisfiable = %q, want ScheduleAnyway (a hard DoNotSchedule would risk an availability trap)", key, c.WhenUnsatisfiable)
		}
		if c.LabelSelector == nil || !reflect.DeepEqual(c.LabelSelector.MatchLabels, podLabels) {
			t.Errorf("[%s] LabelSelector = %+v, want matchLabels %+v (this pool's own pods only)", key, c.LabelSelector, podLabels)
		}
	}
}

func TestBuildPodSpec_WarmPoolZoneCoverageRequired_HardensZoneConstraintOnly(t *testing.T) {
	podLabels := map[string]string{testLabels().WarmPoolLabelKey: "example-warmpool-default"}
	for _, required := range []bool{false, true} {
		podSpec, err := testPod().buildPodSpec(BoxSpec{
			Name: "warm1", Image: validDigestImage, PodLabels: podLabels,
			WarmPoolTopologySpread:       true,
			WarmPoolZoneCoverageRequired: required,
		})
		if err != nil {
			t.Fatalf("testPod().buildPodSpec(required=%v): %v", required, err)
		}
		byKey := map[string]corev1.TopologySpreadConstraint{}
		for _, c := range podSpec.TopologySpreadConstraints {
			byKey[c.TopologyKey] = c
		}
		wantZone := corev1.ScheduleAnyway
		if required {
			wantZone = corev1.DoNotSchedule
		}
		if got := byKey[topologyZoneLabelKey].WhenUnsatisfiable; got != wantZone {
			t.Errorf("required=%v: zone WhenUnsatisfiable = %q, want %q", required, got, wantZone)
		}
		if got := byKey[topologyHostnameLabelKey].WhenUnsatisfiable; got != corev1.ScheduleAnyway {
			t.Errorf("required=%v: hostname WhenUnsatisfiable = %q, want ScheduleAnyway unconditionally (never hardened by this field)", required, got)
		}
	}
}

// TestBuildPodSpec_WarmPoolZoneMinDomains_SetsMinDomainsAndNodeTaintsPolicy is
// the minDomains rework's own proof.
func TestBuildPodSpec_WarmPoolZoneMinDomains_SetsMinDomainsAndNodeTaintsPolicy(t *testing.T) {
	podLabels := map[string]string{testLabels().WarmPoolLabelKey: "example-warmpool-default"}
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "warm1", Image: validDigestImage, PodLabels: podLabels,
		WarmPoolTopologySpread:       true,
		WarmPoolZoneCoverageRequired: true,
		WarmPoolZoneMinDomains:       3,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	byKey := map[string]corev1.TopologySpreadConstraint{}
	for _, c := range podSpec.TopologySpreadConstraints {
		byKey[c.TopologyKey] = c
	}
	zone := byKey[topologyZoneLabelKey]
	if zone.MinDomains == nil || *zone.MinDomains != 3 {
		t.Fatalf("zone.MinDomains = %v, want a non-nil pointer to 3", zone.MinDomains)
	}
	if zone.NodeTaintsPolicy == nil || *zone.NodeTaintsPolicy != corev1.NodeInclusionPolicyHonor {
		t.Errorf("zone.NodeTaintsPolicy = %v, want a non-nil pointer to Honor", zone.NodeTaintsPolicy)
	}
	hostname := byKey[topologyHostnameLabelKey]
	if hostname.MinDomains != nil {
		t.Errorf("hostname.MinDomains = %v, want nil (this field never hardens the hostname axis)", hostname.MinDomains)
	}
	if hostname.NodeTaintsPolicy != nil {
		t.Errorf("hostname.NodeTaintsPolicy = %v, want nil (this field never hardens the hostname axis)", hostname.NodeTaintsPolicy)
	}
}

func TestBuildPodSpec_WarmPoolZoneMinDomains_NoOpWithoutCoverageRequired(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "warm1", Image: validDigestImage,
		WarmPoolTopologySpread: true,
		WarmPoolZoneMinDomains: 3,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	for _, c := range podSpec.TopologySpreadConstraints {
		if c.MinDomains != nil {
			t.Errorf("[%s] MinDomains = %v, want nil when WarmPoolZoneCoverageRequired is false", c.TopologyKey, c.MinDomains)
		}
		if c.NodeTaintsPolicy != nil {
			t.Errorf("[%s] NodeTaintsPolicy = %v, want nil when WarmPoolZoneCoverageRequired is false", c.TopologyKey, c.NodeTaintsPolicy)
		}
	}
}

func TestBuildPodSpec_WarmPoolZoneMinDomains_ZeroLeavesNilMinDomains(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{
		Name: "warm1", Image: validDigestImage,
		WarmPoolTopologySpread:       true,
		WarmPoolZoneCoverageRequired: true,
	})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	for _, c := range podSpec.TopologySpreadConstraints {
		if c.TopologyKey != topologyZoneLabelKey {
			continue
		}
		if c.MinDomains != nil {
			t.Errorf("zone.MinDomains = %v, want nil for WarmPoolZoneMinDomains=0", c.MinDomains)
		}
		if c.NodeTaintsPolicy == nil || *c.NodeTaintsPolicy != corev1.NodeInclusionPolicyHonor {
			t.Errorf("zone.NodeTaintsPolicy = %v, want a non-nil pointer to Honor even with MinDomains unset", c.NodeTaintsPolicy)
		}
	}
}

func TestBuildPodSpec_GatekeeperEgress_SetsPublicDNS(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, GatekeeperEgressPort: 9080})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.DNSPolicy != corev1.DNSNone {
		t.Errorf("DNSPolicy = %q, want %q", podSpec.DNSPolicy, corev1.DNSNone)
	}
	if podSpec.DNSConfig == nil {
		t.Fatalf("DNSConfig is nil, want public resolvers set")
	}
	want := []string{"8.8.8.8", "1.1.1.1"}
	got := podSpec.DNSConfig.Nameservers
	if len(got) != len(want) {
		t.Fatalf("DNSConfig.Nameservers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("DNSConfig.Nameservers[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestBuildPodSpec_NoGatekeeperEgress_SetsPublicDNS guards the DNS override for
// the gatekeeper-OFF box.
func TestBuildPodSpec_NoGatekeeperEgress_SetsPublicDNS(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if podSpec.DNSPolicy != corev1.DNSNone {
		t.Errorf("DNSPolicy = %q, want %q", podSpec.DNSPolicy, corev1.DNSNone)
	}
	if podSpec.DNSConfig == nil {
		t.Fatalf("DNSConfig is nil, want public resolvers set")
	}
	want := []string{"8.8.8.8", "1.1.1.1"}
	got := podSpec.DNSConfig.Nameservers
	if len(got) != len(want) {
		t.Fatalf("DNSConfig.Nameservers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("DNSConfig.Nameservers[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestBoxNetworkPolicy_GatekeeperEgress_SetsNetworkPolicy(t *testing.T) {
	spec := BoxSpec{Name: "box1", Image: validDigestImage, GatekeeperEgressPort: 9080}
	obj := boxPolicyObject(spec)

	ingress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "ingress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.ingress found=%v, err=%v, want present", found, err)
	}
	if !ingressAllowsFrom(t, ingress, "example", "app.kubernetes.io/name", "example") {
		t.Errorf("spec.networkPolicy.ingress = %+v, want a rule allowing from ns=example pod app.kubernetes.io/name=example (control plane)", ingress)
	}
	if !controlPlaneIngressAllPorts(t, ingress) {
		t.Errorf("spec.networkPolicy.ingress = %+v, want the control-plane rule to carry no ports field (all ports)", ingress)
	}

	egress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "egress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.egress found=%v, err=%v, want present", found, err)
	}
	if !egressAllowsPublicInternet(t, egress) {
		t.Errorf("spec.networkPolicy.egress = %+v, want the controller's own public-internet rule (0.0.0.0/0 minus RFC1918, ::/0 minus ULA/link-local)", egress)
	}
	if !egressAllowsTo(t, egress, "example", "app.kubernetes.io/name", "example-gatekeeper", "TCP", 9080) {
		t.Errorf("spec.networkPolicy.egress = %+v, want a rule allowing ns=example pod app.kubernetes.io/name=example-gatekeeper TCP/9080", egress)
	}

	if _, found, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "networkPolicy", "podSelector"); found {
		t.Errorf("spec.networkPolicy.podSelector present, want absent (controller-managed only)")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "networkPolicy", "policyTypes"); found {
		t.Errorf("spec.networkPolicy.policyTypes present, want absent (controller-managed only)")
	}
}

func TestBoxNetworkPolicy_NoGatekeeperEgress_EmitsControlPlaneOnly(t *testing.T) {
	spec := BoxSpec{Name: "box1", Image: validDigestImage}
	obj := boxPolicyObject(spec)

	ingress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "ingress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.ingress found=%v, err=%v, want present", found, err)
	}
	if len(ingress) != 1 {
		t.Fatalf("spec.networkPolicy.ingress has %d rules, want exactly 1 (control-plane): %+v", len(ingress), ingress)
	}
	if !ingressAllowsFrom(t, ingress, "example", "app.kubernetes.io/name", "example") {
		t.Errorf("spec.networkPolicy.ingress = %+v, want a control-plane rule from ns=example pod app.kubernetes.io/name=example", ingress)
	}
	if ingressHasIPBlock(t, ingress) {
		t.Errorf("spec.networkPolicy.ingress = %+v, want no ipBlock peer on any ingress rule", ingress)
	}
	if !controlPlaneIngressAllPorts(t, ingress) {
		t.Errorf("spec.networkPolicy.ingress = %+v, want the control-plane rule to carry no ports field (all ports)", ingress)
	}

	egress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "egress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.egress found=%v, err=%v, want present", found, err)
	}
	if !egressAllowsPublicInternet(t, egress) {
		t.Errorf("spec.networkPolicy.egress = %+v, want the controller's own public-internet rule", egress)
	}
	if egressAllowsTo(t, egress, "example", "app.kubernetes.io/name", "example-gatekeeper", "TCP", 9080) {
		t.Errorf("spec.networkPolicy.egress = %+v, want NO gatekeeper egress rule when gatekeeper is off", egress)
	}
}

func TestBoxNetworkPolicy_ControlPlaneIngressAllPorts(t *testing.T) {
	cases := []struct {
		name  string
		ports []int
	}{
		{name: "no declared ports (nil)", ports: nil},
		{name: "no declared ports (empty)", ports: []int{}},
		{name: "some declared ports", ports: []int{8000, 3000}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := BoxSpec{Name: "box1", Image: validDigestImage, Ports: tc.ports}
			obj := boxPolicyObject(spec)
			ingress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "ingress")
			if err != nil || !found {
				t.Fatalf("spec.networkPolicy.ingress found=%v, err=%v, want present", found, err)
			}
			if len(ingress) != 1 {
				t.Fatalf("spec.networkPolicy.ingress has %d rules, want exactly 1 (control-plane): %+v", len(ingress), ingress)
			}
			if !ingressAllowsFrom(t, ingress, "example", "app.kubernetes.io/name", "example") {
				t.Errorf("spec.networkPolicy.ingress = %+v, want a control-plane rule from ns=example pod app.kubernetes.io/name=example", ingress)
			}
			if !controlPlaneIngressAllPorts(t, ingress) {
				t.Errorf("spec.networkPolicy.ingress = %+v, want the control-plane rule to carry no ports field (all ports), independent of spec.Ports", ingress)
			}
			if ingressHasIPBlock(t, ingress) {
				t.Errorf("spec.networkPolicy.ingress = %+v, want no ipBlock peer on any ingress rule", ingress)
			}
		})
	}
}

func TestBoxNetworkPolicy_ControlPlanePodCIDRs_AddsIPBlockPeer(t *testing.T) {
	spec := BoxSpec{
		Name:                 "box1",
		Image:                validDigestImage,
		ControlPlanePodCIDRs: []string{"10.16.0.0/14", "10.8.0.0/20"},
	}
	obj := boxPolicyObject(spec)

	ingress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "ingress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.ingress found=%v, err=%v, want present", found, err)
	}
	if len(ingress) != 1 {
		t.Fatalf("spec.networkPolicy.ingress has %d rules, want exactly 1 (control-plane selector/ipBlock): %+v", len(ingress), ingress)
	}
	if !ingressAllowsFrom(t, ingress, "example", "app.kubernetes.io/name", "example") {
		t.Errorf("spec.networkPolicy.ingress = %+v, want the control-plane selector peer still present", ingress)
	}
	for _, cidr := range spec.ControlPlanePodCIDRs {
		if !ingressAllowsFromCIDR(t, ingress, cidr) {
			t.Errorf("spec.networkPolicy.ingress = %+v, want an ipBlock peer for %q carrying no ports field (all ports)", ingress, cidr)
		}
	}
	if !controlPlaneIngressAllPorts(t, ingress) {
		t.Errorf("spec.networkPolicy.ingress = %+v, want the control-plane SELECTOR rule to still carry no ports field (all ports)", ingress)
	}
}

func TestBoxNetworkPolicy_NoControlPlanePodCIDRs_NoIPBlockPeer(t *testing.T) {
	spec := BoxSpec{Name: "box1", Image: validDigestImage}
	obj := boxPolicyObject(spec)
	ingress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "ingress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.ingress found=%v, err=%v, want present", found, err)
	}
	if ingressHasIPBlock(t, ingress) {
		t.Errorf("spec.networkPolicy.ingress = %+v, want no ipBlock peer when ControlPlanePodCIDRs is unset (home region)", ingress)
	}
}

func ingressAllowsFrom(t *testing.T, ingress []interface{}, ns, label, value string) bool {
	t.Helper()
	for _, rule := range ingress {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		from, _, _ := unstructured.NestedSlice(ruleMap, "from")
		for _, peer := range from {
			if peerMatchesNamespaceAndPod(peer, ns, label, value) {
				return true
			}
		}
	}
	return false
}

func egressAllowsTo(t *testing.T, egress []interface{}, ns, label, value, protocol string, port int64) bool {
	t.Helper()
	for _, rule := range egress {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		to, _, _ := unstructured.NestedSlice(ruleMap, "to")
		matchesPeer := false
		for _, peer := range to {
			if peerMatchesNamespaceAndPod(peer, ns, label, value) {
				matchesPeer = true
			}
		}
		if !matchesPeer {
			continue
		}
		ports, _, _ := unstructured.NestedSlice(ruleMap, "ports")
		for _, p := range ports {
			portMap, ok := p.(map[string]interface{})
			if !ok {
				continue
			}
			gotProtocol, _, _ := unstructured.NestedString(portMap, "protocol")
			gotPort, _, _ := unstructured.NestedInt64(portMap, "port")
			if gotProtocol == protocol && gotPort == port {
				return true
			}
		}
	}
	return false
}

func egressAllowsPublicInternet(t *testing.T, egress []interface{}) bool {
	t.Helper()
	for _, rule := range egress {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		to, _, _ := unstructured.NestedSlice(ruleMap, "to")
		for _, peer := range to {
			peerMap, ok := peer.(map[string]interface{})
			if !ok {
				continue
			}
			cidr, _, _ := unstructured.NestedString(peerMap, "ipBlock", "cidr")
			except, _, _ := unstructured.NestedStringSlice(peerMap, "ipBlock", "except")
			if cidr == "0.0.0.0/0" && containsAll(except, "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16") {
				return true
			}
		}
	}
	return false
}

func ingressHasIPBlock(t *testing.T, ingress []interface{}) bool {
	t.Helper()
	for _, rule := range ingress {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		from, _, _ := unstructured.NestedSlice(ruleMap, "from")
		for _, peer := range from {
			peerMap, ok := peer.(map[string]interface{})
			if !ok {
				continue
			}
			if _, found, _ := unstructured.NestedFieldNoCopy(peerMap, "ipBlock"); found {
				return true
			}
		}
	}
	return false
}

func ingressAllowsFromCIDR(t *testing.T, ingress []interface{}, cidr string) bool {
	t.Helper()
	for _, rule := range ingress {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		from, _, _ := unstructured.NestedSlice(ruleMap, "from")
		hasCIDR := false
		for _, peer := range from {
			peerMap, ok := peer.(map[string]interface{})
			if !ok {
				continue
			}
			gotCIDR, found, _ := unstructured.NestedString(peerMap, "ipBlock", "cidr")
			if found && gotCIDR == cidr {
				hasCIDR = true
			}
		}
		if hasCIDR {
			_, portsFound, _ := unstructured.NestedFieldNoCopy(ruleMap, "ports")
			return !portsFound
		}
	}
	return false
}

func controlPlaneIngressAllPorts(t *testing.T, ingress []interface{}) bool {
	t.Helper()
	for _, rule := range ingress {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		from, _, _ := unstructured.NestedSlice(ruleMap, "from")
		matchesPeer := false
		for _, peer := range from {
			if peerMatchesNamespaceAndPod(peer, "example", "app.kubernetes.io/name", "example") {
				matchesPeer = true
			}
		}
		if !matchesPeer {
			continue
		}
		_, found, _ := unstructured.NestedFieldNoCopy(ruleMap, "ports")
		return !found
	}
	return false
}

func peerMatchesNamespaceAndPod(peer interface{}, ns, label, value string) bool {
	peerMap, ok := peer.(map[string]interface{})
	if !ok {
		return false
	}
	gotNS, _, _ := unstructured.NestedString(peerMap, "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name")
	gotLabel, _, _ := unstructured.NestedString(peerMap, "podSelector", "matchLabels", label)
	return gotNS == ns && gotLabel == value
}

func containsAll(haystack []string, wants ...string) bool {
	for _, w := range wants {
		found := false
		for _, h := range haystack {
			if h == w {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

const neonDNSResolverIPForTest = "10.96.0.53"

func TestBuildPodSpec_NeonDNSResolver_PrimaryNameserver(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, DNSNameserver: neonDNSResolverIPForTest})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	want := []string{neonDNSResolverIPForTest, "8.8.8.8", "1.1.1.1"}
	got := podSpec.DNSConfig.Nameservers
	if !reflect.DeepEqual(got, want) {
		t.Errorf("DNSConfig.Nameservers = %v, want %v (resolver IP PRIMARY, public DNS secondary)", got, want)
	}
}

func TestBuildPodSpec_NoNeonDNSResolver_PublicDNSOnly(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	want := []string{"8.8.8.8", "1.1.1.1"}
	got := podSpec.DNSConfig.Nameservers
	if !reflect.DeepEqual(got, want) {
		t.Errorf("DNSConfig.Nameservers = %v, want %v", got, want)
	}
}

func TestBuildPodSpec_NeonDNSResolver_UniformAcrossColdAndWarm(t *testing.T) {
	cold, err := testPod().buildPodSpec(BoxSpec{Name: "box1", Image: validDigestImage, DNSNameserver: neonDNSResolverIPForTest})
	if err != nil {
		t.Fatalf("buildPodSpec (cold): %v", err)
	}
	warmSpec := WarmPoolSpec{
		Name: "example-warmpool-default", Image: validDigestImage,
		CPUMillis: 2000, MemoryMiB: 16384, Replicas: 2,
		DNSNameserver: neonDNSResolverIPForTest,
	}
	warm, err := testPod().buildPodSpec(testLabels().warmPoolBoxSpec(warmSpec))
	if err != nil {
		t.Fatalf("buildPodSpec (warm): %v", err)
	}
	if !reflect.DeepEqual(cold.DNSConfig, warm.DNSConfig) {
		t.Errorf("cold DNSConfig = %+v, warm DNSConfig = %+v, want identical", cold.DNSConfig, warm.DNSConfig)
	}
	if cold.DNSPolicy != warm.DNSPolicy {
		t.Errorf("cold DNSPolicy = %q, warm DNSPolicy = %q, want identical", cold.DNSPolicy, warm.DNSPolicy)
	}
}

func TestBoxNetworkPolicy_NeonDNSEgress_SetsNetworkPolicy(t *testing.T) {
	d := testDeployment()
	d.ExtraEgress = []EgressPeer{{PeerRef: PeerRef{Namespace: "example", Labels: map[string]string{"app.kubernetes.io/name": "example-neon-dns"}}, Port: 53, Protocols: []string{"TCP", "UDP"}}}
	obj := boxPolicyObjectFor(d, BoxSpec{Name: "box1", Image: validDigestImage})
	egress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "egress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.egress found=%v, err=%v, want present", found, err)
	}
	if !egressAllowsTo(t, egress, "example", "app.kubernetes.io/name", "example-neon-dns", "TCP", 53) {
		t.Errorf("spec.networkPolicy.egress = %+v, want a TCP/53 rule to example-neon-dns", egress)
	}
	if !egressAllowsTo(t, egress, "example", "app.kubernetes.io/name", "example-neon-dns", "UDP", 53) {
		t.Errorf("spec.networkPolicy.egress = %+v, want a UDP/53 rule to example-neon-dns", egress)
	}
}

func TestBoxNetworkPolicy_NoNeonDNSEgress_OmitsRule(t *testing.T) {
	spec := BoxSpec{Name: "box1", Image: validDigestImage}
	obj := boxPolicyObject(spec)
	egress, found, err := unstructured.NestedSlice(obj.Object, "spec", "networkPolicy", "egress")
	if err != nil || !found {
		t.Fatalf("spec.networkPolicy.egress found=%v, err=%v, want present", found, err)
	}
	if egressAllowsTo(t, egress, "example", "app.kubernetes.io/name", "example-neon-dns", "TCP", 53) {
		t.Errorf("spec.networkPolicy.egress = %+v, want NO example-neon-dns rule without an extra egress peer", egress)
	}
	if egressAllowsTo(t, egress, "example", "app.kubernetes.io/name", "example-neon-dns", "UDP", 53) {
		t.Errorf("spec.networkPolicy.egress = %+v, want NO example-neon-dns rule without an extra egress peer", egress)
	}
}

func TestWarmPoolBoxSpec_ForwardsNeonDNS(t *testing.T) {
	spec := WarmPoolSpec{
		Name: "example-warmpool-default", Image: validDigestImage,
		DNSNameserver: neonDNSResolverIPForTest,
	}
	boxSpec := testLabels().warmPoolBoxSpec(spec)
	if boxSpec.DNSNameserver != neonDNSResolverIPForTest {
		t.Errorf("testLabels().warmPoolBoxSpec(...).DNSNameserver = %q, want %q", boxSpec.DNSNameserver, neonDNSResolverIPForTest)
	}
}

func TestWarmPoolBoxSpec_TopologySpreadTrueEvenWithNoZones(t *testing.T) {
	spec := WarmPoolSpec{Name: "example-warmpool-default", Image: validDigestImage}
	boxSpec := testLabels().warmPoolBoxSpec(spec)
	if !boxSpec.WarmPoolTopologySpread {
		t.Errorf("testLabels().warmPoolBoxSpec(...).WarmPoolTopologySpread = false, want true even with no configured zones")
	}
}

func TestWarmPoolBoxSpec_SetsZoneCoverageRequired(t *testing.T) {
	spec := WarmPoolSpec{Name: "example-warmpool-default", Image: validDigestImage}
	boxSpec := testLabels().warmPoolBoxSpec(spec)
	if !boxSpec.WarmPoolZoneCoverageRequired {
		t.Errorf("testLabels().warmPoolBoxSpec(...).WarmPoolZoneCoverageRequired = false, want true")
	}
}

func TestWarmPoolBoxSpec_MinDomainsFromZoneCountCappedByReplicas(t *testing.T) {
	cases := []struct {
		name      string
		zoneCount int
		replicas  int
		want      int32
	}{
		{"zoneCount below replicas", 3, 4, 3},
		{"replicas below zoneCount (pool smaller than the region)", 4, 2, 2},
		{"equal", 3, 3, 3},
	}
	for _, c := range cases {
		spec := WarmPoolSpec{Name: "example-warmpool-default", Image: validDigestImage, ZoneCount: c.zoneCount, Replicas: c.replicas}
		boxSpec := testLabels().warmPoolBoxSpec(spec)
		if boxSpec.WarmPoolZoneMinDomains != c.want {
			t.Errorf("%s: testLabels().warmPoolBoxSpec(ZoneCount=%d, Replicas=%d).WarmPoolZoneMinDomains = %d, want %d", c.name, c.zoneCount, c.replicas, boxSpec.WarmPoolZoneMinDomains, c.want)
		}
	}
}

func TestWarmPoolBoxSpec_ZeroZoneCountLeavesMinDomainsZero(t *testing.T) {
	spec := WarmPoolSpec{Name: "example-warmpool-default", Image: validDigestImage, Replicas: 4}
	boxSpec := testLabels().warmPoolBoxSpec(spec)
	if boxSpec.WarmPoolZoneMinDomains != 0 {
		t.Errorf("testLabels().warmPoolBoxSpec(ZoneCount=0, Replicas=4).WarmPoolZoneMinDomains = %d, want 0", boxSpec.WarmPoolZoneMinDomains)
	}
}

func TestWarmPoolBoxSpec_NoEnvAndNoReadinessProbeMarker(t *testing.T) {
	spec := WarmPoolSpec{Name: "example-warmpool-default", Image: validDigestImage}
	boxSpec := testLabels().warmPoolBoxSpec(spec)
	if len(boxSpec.Env) != 0 {
		t.Errorf("testLabels().warmPoolBoxSpec(...).Env = %v, want empty -- a pause-style placeholder reads no environment", boxSpec.Env)
	}
	if !boxSpec.WarmNoReadinessProbe {
		t.Errorf("testLabels().warmPoolBoxSpec(...).WarmNoReadinessProbe = false, want true")
	}
}

func TestBuildPodSpec_WarmNoReadinessProbe_OmitsProbeEntirely(t *testing.T) {
	podSpec, err := testPod().buildPodSpec(BoxSpec{Name: "warm1", Image: validDigestImage, WarmNoReadinessProbe: true})
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if probe := podSpec.Containers[0].ReadinessProbe; probe != nil {
		t.Errorf("ReadinessProbe = %+v, want nil (no probe at all)", probe)
	}
}

func TestBuildPodSpec_EphemeralStorageOverride(t *testing.T) {
	tests := []struct {
		name     string
		specMiB  int
		wantSize string
	}{
		{name: "zero keeps the fleet default", specMiB: 0, wantSize: wantEphemeral},
		{name: "override replaces the fleet default", specMiB: 10240, wantSize: "10Gi"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			podSpec, err := testPod().buildPodSpec(BoxSpec{
				Name:                "box1",
				Image:               validDigestImage,
				CPUMillis:           8000,
				MemoryMiB:           65536,
				EphemeralStorageMiB: tt.specMiB,
			})
			if err != nil {
				t.Fatalf("buildPodSpec: %v", err)
			}
			c := podSpec.Containers[0]
			lim := c.Resources.Limits[corev1.ResourceEphemeralStorage]
			if got := lim.String(); got != tt.wantSize {
				t.Errorf("Limits[ephemeral-storage] = %s, want %s", got, tt.wantSize)
			}
			req := c.Resources.Requests[corev1.ResourceEphemeralStorage]
			if got := req.String(); got != tt.wantSize {
				t.Errorf("Requests[ephemeral-storage] = %s, want %s (requests must equal limits for Guaranteed QoS)", got, tt.wantSize)
			}
		})
	}
}

func TestBuildPodSpec_NodeName(t *testing.T) {
	spec := BoxSpec{Name: "box1", Image: validDigestImage, CPUMillis: 7000, MemoryMiB: 24576}

	unpinned, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if unpinned.Affinity != nil || unpinned.NodeName != "" {
		t.Errorf("empty NodeName: Affinity=%v NodeName=%q, want neither set", unpinned.Affinity, unpinned.NodeName)
	}

	spec.NodeName = "gk3-example-warm-node-a"
	pinned, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if pinned.NodeName != "" {
		t.Errorf("PodSpec.NodeName = %q, want empty", pinned.NodeName)
	}
	want := corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{{
		Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{spec.NodeName},
	}}}
	req := pinned.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if !reflect.DeepEqual(req.NodeSelectorTerms, []corev1.NodeSelectorTerm{want}) {
		t.Errorf("required terms = %+v, want %+v", req.NodeSelectorTerms, want)
	}
	if _, ok := pinned.NodeSelector["kubernetes.io/hostname"]; ok {
		t.Errorf("NodeSelector carries kubernetes.io/hostname")
	}

	again, err := testPod().buildPodSpec(spec)
	if err != nil {
		t.Fatalf("buildPodSpec: %v", err)
	}
	if !reflect.DeepEqual(pinned.Affinity, again.Affinity) {
		t.Errorf("a re-rendered pod spec differs: %+v vs %+v", pinned.Affinity, again.Affinity)
	}
}

func TestBuildPVC_StorageClass(t *testing.T) {
	pvc := buildPVC("box1", testNamespace, "", 20)
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != defaultDiskStorageClass {
		t.Errorf("StorageClassName = %v, want %q for an unset class", pvc.Spec.StorageClassName, defaultDiskStorageClass)
	}

	pvc = buildPVC("box1", testNamespace, "hyperdisk-balanced", 20)
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "hyperdisk-balanced" {
		t.Errorf("StorageClassName = %v, want hyperdisk-balanced", pvc.Spec.StorageClassName)
	}
}

func TestBuildGoldenPVC_UsesTheConfiguredStorageClass(t *testing.T) {
	pvc := buildGoldenPVC("box1", testNamespace, "hyperdisk-balanced", 20, "golden-web-gen1")
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "hyperdisk-balanced" {
		t.Errorf("StorageClassName = %v, want hyperdisk-balanced", pvc.Spec.StorageClassName)
	}
	if pvc.Spec.DataSource == nil {
		t.Error("DataSource = nil; the golden restore source must survive the storage-class change")
	}
}
