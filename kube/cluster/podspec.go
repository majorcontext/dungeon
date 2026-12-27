package cluster

import (
	"fmt"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"go.majorcontext.com/dungeon/kube/scratch"
	"go.majorcontext.com/dungeon/sandbox/imageref"
)

// isDigestPinned reports whether image is a digest-pinned OCI reference
// ("repo@algo:hex" or "repo:tag@algo:hex"). The server's request gate shares the
// rule through imageref.ValidateDigest.
func isDigestPinned(image string) bool {
	return imageref.ValidateDigest(image) == nil
}

// buildPodSpec builds the PodSpec for a box with every field the gVisor addon
// requires. It returns ErrNotDigest for an image that is not digest-pinned.
func (k podShape) buildPodSpec(spec BoxSpec) (corev1.PodSpec, error) {
	if !isDigestPinned(spec.Image) {
		return corev1.PodSpec{}, notDigestError(spec.Image)
	}
	if spec.InjectRuntimeFrom != "" && !isDigestPinned(spec.InjectRuntimeFrom) {
		return corev1.PodSpec{}, notDigestError(spec.InjectRuntimeFrom)
	}

	cpu := resource.NewMilliQuantity(int64(spec.CPUMillis), resource.DecimalSI)
	cpuLimit := cpu
	if spec.CPULimitMillis > 0 {
		cpuLimit = resource.NewMilliQuantity(int64(spec.CPULimitMillis), resource.DecimalSI)
	}
	mem := resource.NewQuantity(int64(spec.MemoryMiB)*1024*1024, resource.BinarySI)
	ephemeralMiB := EphemeralStorageLimitMiB
	if spec.EphemeralStorageMiB > 0 {
		ephemeralMiB = spec.EphemeralStorageMiB
	}
	if spec.DiskRef == "" && spec.DataSizeLimitMiB > 0 {
		ephemeralMiB += spec.DataSizeLimitMiB
	}
	ephemeral := resource.NewQuantity(int64(ephemeralMiB)*1024*1024, resource.BinarySI)
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:              *cpu,
			corev1.ResourceMemory:           *mem,
			corev1.ResourceEphemeralStorage: *ephemeral,
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:              *cpuLimit,
			corev1.ResourceMemory:           *mem,
			corev1.ResourceEphemeralStorage: *ephemeral,
		},
	}

	container := corev1.Container{
		Name:            sandboxContainerName,
		Image:           spec.Image,
		Command:         spec.Command,
		Resources:       resources,
		ReadinessProbe:  k.buildReadinessProbe(spec),
		SecurityContext: sandboxSecurityContext(),
	}
	if spec.EnvFromSecret != "" {
		optional := true
		container.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: spec.EnvFromSecret}, Optional: &optional}}}
	}

	for _, p := range spec.Ports {
		container.Ports = append(container.Ports, corev1.ContainerPort{ContainerPort: int32(p)})
	}

	for _, k := range sortedKeys(spec.Env) {
		container.Env = append(container.Env, corev1.EnvVar{Name: k, Value: spec.Env[k]})
	}

	var volumes []corev1.Volume
	if spec.DiskRef != "" {
		volumes = append(volumes, corev1.Volume{
			Name: diskVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: spec.DiskRef,
				},
			},
		})
		container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
			Name:      diskVolumeName,
			MountPath: spec.MountPath,
		})
	}

	if spec.DiskRef == "" && spec.DataSizeLimitMiB > 0 {
		volumes = append(volumes, corev1.Volume{Name: diskVolumeName, VolumeSource: dataVolumeSource(spec)})
		container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
			Name:      diskVolumeName,
			MountPath: spec.MountPath,
		})
	}

	addWarmDisk(spec, &volumes, &container)

	// repo_image: the sandbox runtime is copied to a dedicated mount path, never shadow-mounted
	// over the foreign image's /usr/local/bin. The explicit Command and platform env win over
	// spec.Command and spec.Env, so the pinned harness always runs.
	if spec.InjectRuntimeFrom != "" {
		volumes = append(volumes, corev1.Volume{
			Name:         k.RuntimeVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		})
		container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
			Name:      k.RuntimeVolumeName,
			MountPath: k.Runtime.MountDir,
		})
		container.Command = []string{k.Runtime.MountDir + "/entrypoint.sh"}
		container.Env = append(container.Env,
			corev1.EnvVar{Name: "HARNESS_BIN", Value: k.Runtime.MountDir + "/harness"},
			corev1.EnvVar{Name: "PATH", Value: k.Runtime.MountDir + ":/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
		)
	}

	volumes = append(volumes, corev1.Volume{
		Name:         k.RunDirVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name:      k.RunDirVolumeName,
		MountPath: k.Runtime.RunDir,
	})

	volumes = append(volumes, corev1.Volume{
		Name:         k.CacheVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
		Name:      k.CacheVolumeName,
		MountPath: k.Runtime.CacheDir,
	})

	if err := k.addBootSecret(spec, &volumes, &container); err != nil {
		return corev1.PodSpec{}, err
	}

	// FSGroup makes mounted PVCs group-writable for the non-root user. OnRootMismatch skips
	// the recursive ownership walk on restored golden disks.
	podSpec := corev1.PodSpec{
		Containers:                   []corev1.Container{container},
		Volumes:                      volumes,
		AutomountServiceAccountToken: boolPtr(false),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:        boolPtr(true),
			RunAsUser:           int64Ptr(sandboxRunAsUID),
			FSGroup:             int64Ptr(fsGroupVolumeGID),
			FSGroupChangePolicy: fsGroupChangePolicyPtr(corev1.FSGroupChangeOnRootMismatch),
		},
		// Never set PreemptionPolicy: Never disables preemption.
		PriorityClassName: spec.PriorityClassName,
	}
	if err := k.addWorkspace(spec, &podSpec); err != nil {
		return corev1.PodSpec{}, err
	}
	spec.runtime.apply(&podSpec, spec.Placement.Arch())
	if spec.InjectRuntimeFrom != "" {
		podSpec.InitContainers = append([]corev1.Container{k.buildInjectRuntimeInitContainer(spec.InjectRuntimeFrom, spec.Workspace != nil)}, podSpec.InitContainers...)
	}

	// Only warm placeholders take the short grace.
	podSpec.TerminationGracePeriodSeconds = int64Ptr(boxPodTerminationGracePeriodSeconds)
	if spec.WarmFastTerminationGrace {
		podSpec.TerminationGracePeriodSeconds = int64Ptr(warmPodTerminationGracePeriodSeconds)
	}

	// The hostname constraint spreads placeholders across nodes so N placeholders warm N nodes.
	// It stays soft: a hard constraint could wedge the pool when nodes are scarce.
	if spec.WarmPoolTopologySpread {
		zoneWhenUnsatisfiable := corev1.ScheduleAnyway
		if spec.WarmPoolZoneCoverageRequired {
			zoneWhenUnsatisfiable = corev1.DoNotSchedule
		}
		zoneConstraint := corev1.TopologySpreadConstraint{
			MaxSkew:           1,
			TopologyKey:       topologyZoneLabelKey,
			WhenUnsatisfiable: zoneWhenUnsatisfiable,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: spec.PodLabels},
		}
		if spec.WarmPoolZoneCoverageRequired {
			// Honor keeps tainted nodes this pod cannot tolerate out of the
			// autoscaler's domain count.
			honor := corev1.NodeInclusionPolicyHonor
			zoneConstraint.NodeTaintsPolicy = &honor
			// MinDomains makes the pod Pending while a zone has no node, which
			// triggers scale-up there. It is valid only with DoNotSchedule.
			if spec.WarmPoolZoneMinDomains > 0 {
				zoneConstraint.MinDomains = int32Ptr(spec.WarmPoolZoneMinDomains)
			}
		}
		podSpec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{
			zoneConstraint,
			{
				MaxSkew:           1,
				TopologyKey:       topologyHostnameLabelKey,
				WhenUnsatisfiable: corev1.ScheduleAnyway,
				LabelSelector:     &metav1.LabelSelector{MatchLabels: spec.PodLabels},
			},
		}
	}
	if spec.NodeName != "" {
		requireNode(&podSpec, spec.NodeName)
	}

	// The egress policy blocks RFC1918, so ClusterFirst resolves nothing.
	// The site resolver goes first; public DNS is the fallback.
	var nameservers []string
	if spec.DNSNameserver != "" {
		nameservers = append(nameservers, spec.DNSNameserver)
	}
	if !spec.NoPublicEgress {
		nameservers = append(nameservers, "8.8.8.8", "1.1.1.1")
	}
	if len(nameservers) == 0 {
		return corev1.PodSpec{}, fmt.Errorf("sandbox: %q has no public egress and no DNSNameserver", spec.Name)
	}
	podSpec.DNSPolicy = corev1.DNSNone
	podSpec.DNSConfig = &corev1.PodDNSConfig{
		Nameservers: nameservers,
	}

	return podSpec, nil
}

// addWarmDisk adds the per-replica ephemeral volume of a warm-pool pod.
func addWarmDisk(spec BoxSpec, volumes *[]corev1.Volume, container *corev1.Container) {
	// Generic ephemeral volume: every warm-pool replica of the shared PodSpec gets its own PVC.
	// The address of a local copy keeps the PVC spec from aliasing the caller's BoxSpec.
	if spec.WarmDiskSizeGiB > 0 {
		warmDiskSize := resource.NewQuantity(int64(spec.WarmDiskSizeGiB)*1024*1024*1024, resource.BinarySI)
		warmDiskStorageClass := spec.WarmDiskStorageClass
		*volumes = append(*volumes, corev1.Volume{
			Name: warmDiskVolumeName,
			VolumeSource: corev1.VolumeSource{
				Ephemeral: &corev1.EphemeralVolumeSource{
					VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
						Spec: corev1.PersistentVolumeClaimSpec{
							AccessModes:      boxDiskAccessModes(),
							StorageClassName: &warmDiskStorageClass,
							Resources: corev1.VolumeResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceStorage: *warmDiskSize,
								},
							},
						},
					},
				},
			},
		})
		container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{
			Name:      warmDiskVolumeName,
			MountPath: warmDiskMountPath,
		})
	}
}

// sandboxSecurityContext builds the SecurityContext that every container, init
// included, must carry: the GKE admission policy rejects the template if any
// one omits the capability drop, and PodSecurityContext cannot carry capabilities.
func sandboxSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsNonRoot: boolPtr(true),
		// A numeric uid lets the kubelet verify non-root when the image USER is a name.
		RunAsUser: int64Ptr(sandboxRunAsUID),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		// The restricted PodSecurity profile requires these; gVisor does not substitute.
		AllowPrivilegeEscalation: boolPtr(false),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
}

// injectRuntimeInitContainerResources is a fixed footprint: the init container
// only copies a few small files.
var injectRuntimeInitContainerResources = corev1.ResourceList{
	corev1.ResourceCPU:              *resource.NewMilliQuantity(250, resource.DecimalSI),
	corev1.ResourceMemory:           *resource.NewQuantity(256*1024*1024, resource.BinarySI),
	corev1.ResourceEphemeralStorage: *resource.NewQuantity(256*1024*1024, resource.BinarySI),
}

// buildInjectRuntimeInitContainer builds the init container that copies the runtime files
// into the shared volume. k.Runtime.SourceDir (where the source image keeps the files)
// and k.Runtime.MountDir (where the main container mounts them) are distinct; reusing
// one crashloops the init copy.
func (k podShape) buildInjectRuntimeInitContainer(sourceImage string, withJJ bool) corev1.Container {
	files := k.Runtime.Files
	if withJJ {
		files = append(slices.Clone(files), k.Runtime.WorkspaceFiles...)
	}
	copyCmds := make([]string, 0, len(files)+2)
	for _, rf := range files {
		f := rf.Name
		copy := fmt.Sprintf("cp %s/%s %s/%s", k.Runtime.SourceDir, f, k.Runtime.SeedDir, f)
		if rf.Optional {
			copy = fmt.Sprintf("{ [ ! -e %s/%s ] || cp %s/%s %s/%s; }", k.Runtime.SourceDir, f, k.Runtime.SourceDir, f, k.Runtime.SeedDir, f)
		}
		copyCmds = append(copyCmds, copy)
	}
	copyCmds = append(copyCmds, fmt.Sprintf("chmod 0755 %s/*", k.Runtime.SeedDir))
	script := strings.Join(copyCmds, " && ")

	return corev1.Container{
		Name:            k.RuntimeInitContainerName,
		Image:           sourceImage,
		Command:         []string{"sh", "-c", script},
		SecurityContext: sandboxSecurityContext(),
		VolumeMounts: []corev1.VolumeMount{
			{Name: k.RuntimeVolumeName, MountPath: k.Runtime.SeedDir},
		},
		Resources: corev1.ResourceRequirements{
			Requests: injectRuntimeInitContainerResources,
			Limits:   injectRuntimeInitContainerResources,
		},
	}
}

// buildReadinessProbe builds a box container's readiness probe. It returns nil when
// spec.WarmNoReadinessProbe is set: a warm placeholder never answers its probe. The kubelet's
// PodReady drives the claim's Ready condition, which the spawn wait polls for.
func (k podShape) buildReadinessProbe(spec BoxSpec) *corev1.Probe {
	if spec.WarmReadyFile != "" {
		return &corev1.Probe{
			PeriodSeconds:    2,
			TimeoutSeconds:   2,
			FailureThreshold: 3,
			ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"test", "-f", path.Join(k.Runtime.RunDir, spec.WarmReadyFile)}}},
		}
	}
	if spec.WarmNoReadinessProbe || spec.Readiness.Port == 0 {
		return nil
	}
	return &corev1.Probe{
		InitialDelaySeconds: 1,
		PeriodSeconds:       1,
		TimeoutSeconds:      2,
		FailureThreshold:    5,
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: spec.Readiness.Path,
				Port: intstr.FromInt(spec.Readiness.Port),
			},
		},
	}
}

// buildBoxNetworkPolicySpec builds the NetworkPolicy spec of a box: the base
// rules, a control-plane ingress rule on all ports (the bin-proxy dials any
// port) and optional public-internet, gatekeeper and extra egress rules. PodSelector and
// PolicyTypes are omitted: the caller sets them.
func buildBoxNetworkPolicySpec(d Deployment, spec BoxSpec) map[string]interface{} {
	// An ipBlock peer per CIDR admits a remote region's control plane: a selector
	// cannot match a pod in another cluster. The rule has no ports field.
	controlPlaneFrom := []interface{}{
		peerSelector(d.ControlPlane),
	}
	for _, cidr := range spec.ControlPlanePodCIDRs {
		controlPlaneFrom = append(controlPlaneFrom, map[string]interface{}{
			"ipBlock": map[string]interface{}{
				"cidr": cidr,
			},
		})
	}

	ingress := []interface{}{
		map[string]interface{}{
			"from": controlPlaneFrom,
		},
	}

	egress := []interface{}{}
	if !spec.NoPublicEgress {
		egress = append(egress, map[string]interface{}{
			"to": []interface{}{
				map[string]interface{}{
					"ipBlock": map[string]interface{}{
						"cidr": "0.0.0.0/0",
						"except": []interface{}{
							"10.0.0.0/8",
							"172.16.0.0/12",
							"192.168.0.0/16",
							"169.254.0.0/16",
						},
					},
				},
				map[string]interface{}{
					"ipBlock": map[string]interface{}{
						"cidr": "::/0",
						"except": []interface{}{
							"fc00::/7",
							"fe80::/10",
						},
					},
				},
			},
		})
	}

	// A podSelector is required here: Dataplane V2 forbids a Pod or Service IP in
	// ipBlock and translates a ClusterIP to pod IPs before it evaluates the policy.
	if spec.GatekeeperEgressPort > 0 {
		egress = append(egress, egressRule(EgressPeer{PeerRef: d.Gatekeeper, Port: spec.GatekeeperEgressPort, Protocols: []string{"TCP"}}))
	}

	for _, peer := range d.ExtraEgress {
		egress = append(egress, egressRule(peer))
	}

	return map[string]interface{}{
		"ingress": ingress,
		"egress":  egress,
	}
}

// buildPVC builds the PersistentVolumeClaim EnsureDisk creates: one per
// ID-derived sandbox resource name, on storageClass. Empty selects
// defaultDiskStorageClass. C4A rejects Persistent Disk and needs a Hyperdisk class.
// This is not an Arm split: T2A is Arm and attaches pd-balanced.
func buildPVC(name, namespace, storageClass string, sizeGiB int) *corev1.PersistentVolumeClaim {
	if storageClass == "" {
		storageClass = defaultDiskStorageClass
	}
	size := resource.NewQuantity(int64(sizeGiB)*1024*1024*1024, resource.BinarySI)
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      boxDiskAccessModes(),
			StorageClassName: &storageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: *size,
				},
			},
		},
	}
}

func boolPtr(b bool) *bool       { return &b }
func stringPtr(s string) *string { return &s }
func int64Ptr(i int64) *int64    { return &i }
func int32Ptr(i int32) *int32    { return &i }

func fsGroupChangePolicyPtr(p corev1.PodFSGroupChangePolicy) *corev1.PodFSGroupChangePolicy {
	return &p
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// requireNode pins pod to nodeName with a required metadata.name matchFields
// term. It uses node affinity, not PodSpec.NodeName: that bypasses the scheduler,
// so the box would never preempt the warm placeholder on the node. GKE Warden
// rejects a kubernetes.io/hostname term.
func requireNode(pod *corev1.PodSpec, nodeName string) {
	if pod.Affinity == nil {
		pod.Affinity = &corev1.Affinity{}
	}
	if pod.Affinity.NodeAffinity == nil {
		pod.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	field := corev1.NodeSelectorRequirement{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{nodeName}}
	req := pod.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if req == nil || len(req.NodeSelectorTerms) == 0 {
		pod.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{field}}},
		}
		return
	}
	for i := range req.NodeSelectorTerms {
		req.NodeSelectorTerms[i].MatchFields = append(req.NodeSelectorTerms[i].MatchFields, field)
	}
}

func dataVolumeSource(spec BoxSpec) corev1.VolumeSource {
	if spec.DataCSIDriver != "" {
		return corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
			Driver:           spec.DataCSIDriver,
			VolumeAttributes: map[string]string{scratch.SizeAttribute: strconv.Itoa(spec.DataSizeLimitMiB)},
		}}
	}
	return corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: resource.NewQuantity(int64(spec.DataSizeLimitMiB)*1024*1024, resource.BinarySI)}}
}
