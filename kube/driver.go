package kube

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"go.majorcontext.com/dungeon/kube/cluster"
	"go.majorcontext.com/dungeon/sandbox"
	"go.majorcontext.com/dungeon/sandbox/agentclient"
	"go.majorcontext.com/dungeon/sandbox/clock"
	"go.majorcontext.com/dungeon/sandbox/imageref"
	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// DriverClient is what Driver uses of the Kubernetes client.
type DriverClient interface {
	CreateSandbox(ctx context.Context, spec cluster.BoxSpec) (cluster.SandboxRef, error)
	InspectSandbox(ctx context.Context, boxID string) (cluster.SandboxState, error)
	MarkReplace(ctx context.Context, boxID string) (func(), error)
	CheckCompanionOnly(mode string) error
	AdmitBox(ctx context.Context, boxID string) error
	AdmitEgressClient(ctx context.Context, boxID, client string, f sandbox.Fence) error
	RepairReplaceLeases(ctx context.Context, idleAfter time.Duration) (int, error)
	WarmDiskNode(ctx context.Context, boxPVCName string) (string, error)
	EffectivePlacement(override cluster.NodePlacement) cluster.NodePlacement
	DeleteSandbox(ctx context.Context, name string, fence sandbox.Fence) error
	RaiseSandboxFence(ctx context.Context, name string, fence sandbox.Fence) (gone bool, err error)
	ListClaims(ctx context.Context) ([]cluster.ClaimInfo, error)
	ListPods(ctx context.Context, selector string) ([]sandbox.PodState, error)
	DiskUsers(ctx context.Context, pvc string) ([]cluster.DiskUser, error)
	DiskAttachmentNode(ctx context.Context, pvcName string) (string, error)
	ListDiskAttachments(ctx context.Context) ([]cluster.DiskAttachment, error)
	Naming() sandbox.Naming
	Labels() cluster.LabelKeys
	EgressProvider
	EnsureDisk(ctx context.Context, name string, sizeGiB int, storageClassOverride string, f sandbox.Fence) (string, error)
	EnsureDiskPinned(ctx context.Context, name string, sizeGiB int, storageClassOverride string, f sandbox.Fence) (*sandbox.Pin, error)
	DeleteDisk(ctx context.Context, name string, f sandbox.Fence) error
	DeletePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error
	ListDiskClaims(ctx context.Context) ([]cluster.DiskClaim, error)
	ListColdDisks(ctx context.Context, boxID string) ([]cluster.ColdDisk, error)
	StartPVCJob(ctx context.Context, spec cluster.PVCJobSpec) error
	PVCJobState(ctx context.Context, name string) (cluster.PVCJobState, error)
	DeletePVCJob(ctx context.Context, name string, v cluster.PVCJobVersion) error
	ListPVCJobs(ctx context.Context, labelSelector string) ([]cluster.PVCJobInfo, error)
	DeleteColdDisk(ctx context.Context, name string) error
	DiskBox(ctx context.Context, pvcName string) (string, types.UID, string, error)
	MarkDiskMounted(ctx context.Context, name string) error
	SnapshotBoxDiskFenced(ctx context.Context, boxID, sourcePVC string, sourceUID types.UID, version string, f sandbox.Fence, timeout time.Duration) (string, sandbox.Pin, error)
	ColdSnapshotFence(ctx context.Context, name string) (sandbox.Fence, string, error)
	SnapshotBytes(ctx context.Context, name string) (int64, error)
	DeleteColdSnapshot(ctx context.Context, name string) error
	ListColdSnapshots(ctx context.Context) ([]cluster.ColdSnapshot, error)
	SnapshotsConfigured() bool
	PlainProfile() bool
	ClassShape(class vocab.SizeClass) vocab.Shape
	runscClient
	DiskTerminating(ctx context.Context, pvcName string) (bool, error)
	ConfirmDisk(ctx context.Context, name string, f sandbox.Fence) (cluster.DiskState, error)
	UnattachedRestore(ctx context.Context, pvcName, storageClassOverride string, hints []string) (cluster.UnattachedRestore, error)
	UnattachedSource(ctx context.Context, pvcName string) (string, error)
	PVCZones(ctx context.Context, pvcName string) ([]string, error)
	ZoneWithRoom(ctx context.Context, pvcName, storageClassOverride string, sizeClass vocab.SizeClass, hints []string) ([]string, bool, error)
	EnsureDiskFromSnapshot(ctx context.Context, name string, sizeGiB int, snapshotName, storageClassOverride string, f sandbox.Fence) (string, error)
	AnnotateDiskGoldenVolumeOutcome(ctx context.Context, name, outcome string) error
	GoldenSnapshotBytes(ctx context.Context, name string) (int64, error)
	RestorePin(ctx context.Context, name string, f sandbox.Fence) (*sandbox.Pin, error)
	EnsurePrepull(ctx context.Context, spec cluster.PrepullSpec) (cluster.PrepullReconcileResult, error)
	WatchNodeJoins(ctx context.Context, placement cluster.NodePlacement, ch chan<- struct{}) error
	FreeWarmPlaceholder(ctx context.Context, req cluster.PlaceholderRequest) (string, error)
	ListBootSecrets(ctx context.Context) ([]cluster.BootSecretInfo, error)
	DeleteBootSecret(ctx context.Context, boxID string, f sandbox.Fence) error
	DeleteRestorePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error
	RelocatePin(ctx context.Context, name string) (*sandbox.Pin, error)
	DeleteRelocatePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error
	RestoreBoxDisk(ctx context.Context, spec cluster.ColdRestoreSpec) (string, error)
	ExportDisk(ctx context.Context, pvcName string) (cluster.DiskMove, error)
	ImportDisk(ctx context.Context, pvcName, handle, storageClass string, f sandbox.Fence) (cluster.DiskMove, error)
	PodIP(ctx context.Context, name string) (string, error)
	PodMemoryUsageBytes(ctx context.Context, name string) (usedBytes int64, ok bool, err error)
}

var _ DriverClient = (*cluster.Client)(nil)

// EgressProvider runs the per-box egress companion of one site: the only path by which a box reaches the network.
// The cluster Client runs it as a Deployment, and egressmem keeps it in memory.
type EgressProvider interface {
	// EnsureGatekeeper creates or converges the companion of boxID under f and returns its address. Env is
	// EgressSpec.Env. A later or unprovable holder fails sandbox.ErrFenced.
	EnsureGatekeeper(ctx context.Context, boxID string, env map[string]string, f sandbox.Fence) (addr string, err error)
	EnsureGatekeeperTemplate(ctx context.Context, boxID string, tmpl sandbox.CompanionTemplate, env map[string]string, f sandbox.Fence) (addr string, err error)
	GatekeeperReady(ctx context.Context, boxID string, tmpl sandbox.CompanionTemplate) (bool, error)
	// DeleteGatekeeper fails sandbox.ErrFenced for a later or unprovable holder; a missing companion is not an error.
	DeleteGatekeeper(ctx context.Context, boxID string, f sandbox.Fence) error
	// ListGatekeeperClaims lists the companions with their fences, sorted by box ID.
	ListGatekeeperClaims(ctx context.Context) ([]cluster.GatekeeperClaim, error)
}

// URLScheme builds the public URL of one port of a sandbox.
type URLScheme interface {
	URL(sandboxName string, port int) string
}

// Driver implements sandbox.Driver for the Kubernetes sandbox backend of one site.
type Driver struct {
	Site   string
	Client DriverClient

	// Clock paces the retries of Create and bounds the warm-disk claim. Nil is the real clock.
	Clock clock.Clock

	// DialTimeout bounds the TCP connect of Dial. Zero selects five seconds.
	DialTimeout time.Duration

	Runtime               sandbox.Runtime
	GatekeeperEgressPort  int
	DNSNameserver         string
	ControlPlanePodCIDRs  []string
	JJPoolFor             func(ctx context.Context, source string, class vocab.SizeClass) (poolTemplateName string, ok bool, err error)
	GoldenPoolTemplateFor func(ctx context.Context, source string, class vocab.SizeClass) (poolTemplateName string, ok bool, err error)
	// PoolNoPublicEgress is Spec.NoPublicEgress for the golden-pool replicas. A claimed replica takes the setting of its box.
	PoolNoPublicEgress bool
	WarmDiskEnabled    bool
	WarmDiskObserver   WarmDiskObserver
	PriorityClassName  string
	ImageRegistryHost  string
	// ReservedPorts are the ports that PublicURL refuses.
	ReservedPorts []int
	// PublicScheme builds the public URL of a box port; nil publishes none.
	PublicScheme URLScheme

	PoolWorkspaces sandbox.PoolWorkspaces
	PoolEgress     sandbox.PoolEgress
	// GoldenFallback records a golden adoption that went cold; nil records nothing.
	GoldenFallback sandbox.GoldenFallbackRecorder

	// Pool settings: the placement of the warm pool, the priority classes of the warm and golden pools (a golden replica becomes the compute of a box, so it never takes the warm class), and the storage classes of their volumes.
	PoolPlacement           cluster.NodePlacement
	PrepullPlacement        cluster.NodePlacement
	WarmPoolPriorityClass   string
	GoldenPoolPriorityClass string
	WarmDiskStorageClass    string
	GoldenDiskStorageClass  string
	GoldenSnapshotClass     string

	// TaskServiceAccount runs every task Job; it is required.
	TaskServiceAccount string
	// Logger receives the failure line of a task. Nil selects slog.Default.
	Logger *slog.Logger

	// Workspace turns on virtual workspaces. Nil keeps them off.
	Workspace *WorkspaceConfig

	DisklessDataCSIDriver string

	// AgentPort is the port of the agent in a sandbox. Zero leaves Caps.Exec and Caps.Files absent.
	AgentPort int
	// AgentSealed advertises Caps.Sealer: set it only when every agent of the site serves sealed files
	// (agentserver.Config.SealedDir). It needs AgentPort.
	AgentSealed bool

	agentOnce sync.Once
	agent     *agentclient.Client
}

var _ sandbox.Driver = (*Driver)(nil)

func (d *Driver) name(b sandbox.Key) (string, error) { return d.sandboxName(string(b)) }

func (d *Driver) diskName(spec sandbox.Spec) (string, error) {
	if spec.Diskless {
		if !spec.Volume.IsZero() {
			return "", fmt.Errorf("kube: a diskless box %s has the volume %s", spec.Box, spec.Volume.Ref())
		}
		return "", nil
	}
	if spec.Volume.IsZero() {
		return d.name(spec.Box)
	}
	if spec.Volume.Site() != d.Site {
		return "", fmt.Errorf("kube: volume %s/%s belongs to another site than %q", spec.Volume.Site(), spec.Volume.Ref(), d.Site)
	}
	return spec.Volume.Ref(), nil
}

func (d *Driver) Create(ctx context.Context, spec sandbox.Spec) (sandbox.Created, error) {
	d.logWrite(ctx, "Create", string(spec.Box))
	if spec.NoPublicEgress && d.DNSNameserver == "" {
		return sandbox.Created{}, fmt.Errorf("kube: box %s has no public egress and site %q has no DNSNameserver", spec.Box, d.Site)
	}
	if spec.Adopt {
		if !spec.Workspace.Volume.IsZero() {
			return sandbox.Created{}, nil // a pooled replica holds a clone, not the workspace
		}
		return d.adopt(ctx, spec)
	}
	if spec.CompanionOnly != "" {
		if err := d.Client.CheckCompanionOnly(spec.CompanionOnly); err != nil {
			return sandbox.Created{}, err
		}
	}
	plan, err := d.planCreate(spec)
	if err != nil {
		return sandbox.Created{}, err
	}
	name, disk, place := plan.name, plan.disk, plan.place
	ctx, cancel := context.WithTimeout(ctx, cluster.MaxReplaceDuration)
	defer cancel()
	unmark, err := d.Client.MarkReplace(ctx, string(spec.Box))
	if err != nil {
		return sandbox.Created{}, err
	}
	defer unmark()
	if cur, err := d.Client.InspectSandbox(ctx, string(spec.Box)); err != nil {
		return sandbox.Created{}, err
	} else if cur.Claimed && !sandbox.Acts(cur.Fence, spec.Fence, sandbox.ForCreate) {
		return sandbox.Created{}, fmt.Errorf("%w: %s is held by a later or unprovable attempt", sandbox.ErrSuperseded, spec.Box)
	} else if disk != "" && (!cur.Claimed || cur.Fence.Token != spec.Fence.Token) {
		if err := d.checkAttach(ctx, spec.Box, disk); err != nil {
			return sandbox.Created{}, err
		}
	}
	if disk != "" {
		if err := d.Client.MarkDiskMounted(ctx, disk); err != nil {
			return sandbox.Created{}, err
		}
	}
	bs := d.boxSpec(spec, name, disk, plan.shape, place)
	d.withWorkspace(&bs, plan.workspace, spec.Workspace.Mode)
	if id := sandbox.RequestIDFromContext(ctx); id != "" {
		bs.Annotations = map[string]string{d.Client.Labels().RequestIDAnnotationKey: id}
	}
	if disk != "" && d.warmDiskOn() {
		if bs.NodeName, err = d.Client.WarmDiskNode(ctx, disk); err != nil {
			return sandbox.Created{}, err
		}
	}
	if err := d.createReplacing(ctx, spec.Box, spec.Fence, bs); err != nil {
		return sandbox.Created{}, err
	}
	st, err := d.Client.InspectSandbox(ctx, string(spec.Box))
	if err != nil {
		return sandbox.Created{}, err
	}
	if st.Fence.Token != spec.Fence.Token {
		return sandbox.Created{}, fmt.Errorf("%w: a later attempt replaced the sandbox", sandbox.ErrSuperseded)
	}
	if disk == "" {
		return sandbox.Created{}, nil
	}
	if st.Disk != "" {
		disk = st.Disk
	}
	d.teardownWarmDisk(ctx, name)
	return sandbox.Created{Volume: sandbox.NewVolume(d.Site, disk)}, nil
}

// createPlan is what Create derives from its spec before it touches the cluster.
type createPlan struct {
	name, disk string
	shape      vocab.Shape
	place      cluster.NodePlacement
	workspace  *cluster.WorkspaceMount
}

func (d *Driver) planCreate(spec sandbox.Spec) (createPlan, error) {
	if spec.RuntimeFrom != "" {
		if err := imageref.ValidateDigest(spec.RuntimeFrom); err != nil {
			return createPlan{}, err
		}
	}
	if err := imageref.ValidateDigest(spec.Image); err != nil {
		return createPlan{}, err
	}
	if spec.Fence.Token == "" {
		return createPlan{}, fmt.Errorf("%w: the fence has no token", sandbox.ErrSuperseded)
	}
	var p createPlan
	var err error
	if p.name, err = d.name(spec.Box); err != nil {
		return p, err
	}
	if p.disk, err = d.diskName(spec); err != nil {
		return p, err
	}
	if _, ok := vocab.ShapeByClass[spec.Size]; !ok {
		return p, fmt.Errorf("kube: unknown size class %q", spec.Size)
	}
	p.shape = d.Client.ClassShape(spec.Size)
	p.place = cluster.NodePlacement{ComputeClass: spec.Placement.Class, MachineFamily: spec.Placement.MachineFamily}
	if arch := d.Client.EffectivePlacement(p.place).Arch(); arch != spec.Placement.Arch {
		return p, fmt.Errorf("kube: the placement runs %s and the box needs %s", arch, spec.Placement.Arch)
	}
	p.workspace, err = d.workspaceMount(spec)
	return p, err
}

func (d *Driver) boxSpec(spec sandbox.Spec, name, disk string, shape vocab.Shape, place cluster.NodePlacement) cluster.BoxSpec {
	labels := map[string]string{d.Client.Labels().SpawnTokenLabel: spec.Fence.Token}
	if spec.Fence.Epoch != 0 {
		labels[d.Client.Labels().ClaimEpochLabel] = strconv.FormatUint(spec.Fence.Epoch, 10)
	}
	ephemeralMiB := cmp.Or(spec.EphemeralStorageMiB, shape.EphemeralStorageMiB)
	var dataLimitMiB int
	var dataDriver string
	if spec.Diskless {
		dataLimitMiB, dataDriver = DisklessDataLimitMiB, d.DisklessDataCSIDriver
	}
	return cluster.BoxSpec{
		Name:                 name,
		Image:                imageref.RewriteImageRegistryHost(spec.Image, d.ImageRegistryHost),
		CPUMillis:            shape.CPUMillis,
		CPULimitMillis:       shape.CPULimitMillis,
		MemoryMiB:            shape.MemoryMiB,
		Class:                spec.Size,
		EphemeralStorageMiB:  ephemeralMiB,
		Ports:                spec.Ports,
		Command:              spec.Command,
		Env:                  mergeDurableStorageEnv(d.Runtime.CacheDir, spec.Env, spec.BootEnvNames),
		Boot:                 spec.Boot,
		DiskRef:              disk,
		DataSizeLimitMiB:     dataLimitMiB,
		DataCSIDriver:        dataDriver,
		MountPath:            diskMountPath,
		Labels:               mergeLabels(d.withoutFenceLabels(spec.Labels), labels),
		PodLabels:            map[string]string{d.Client.Labels().BoxIDLabel: string(spec.Box)},
		GatekeeperEgressPort: d.GatekeeperEgressPort,
		PriorityClassName:    d.PriorityClassName,
		DNSNameserver:        d.DNSNameserver,
		ControlPlanePodCIDRs: d.ControlPlanePodCIDRs,
		CompanionOnly:        spec.CompanionOnly,
		NoPublicEgress:       spec.NoPublicEgress,
		FastTermination:      spec.Disposable,
		InjectRuntimeFrom:    imageref.RewriteImageRegistryHost(spec.RuntimeFrom, d.ImageRegistryHost),
		Placement:            place,
	}
}

// createReplacing retries a name conflict that an earlier holder's own delete
// caused, and fails ErrSuperseded for a later or unprovable holder.
func (d *Driver) createReplacing(ctx context.Context, b sandbox.Key, f sandbox.Fence, bs cluster.BoxSpec) error {
	for attempt := 0; ; attempt++ {
		_, err := d.Client.CreateSandbox(ctx, bs)
		if !errors.Is(err, cluster.ErrNameTaken) {
			return err
		}
		st, ierr := d.Client.InspectSandbox(ctx, string(b))
		if ierr != nil {
			return ierr
		}
		if st.Claimed && !sandbox.Acts(st.Fence, f, sandbox.ForCreate) || attempt == maxCreateConflicts {
			return fmt.Errorf("%w: %w", sandbox.ErrSuperseded, err)
		}
		if err := clock.Wait(ctx, clock.Or(d.Clock), createConflictBackoff); err != nil {
			return err
		}
	}
}

// A racing Delete of the earlier holder removes its objects in steps, so the
// name stays taken for a short while; the backoff gives it that time.
const (
	maxCreateConflicts    = 40
	createConflictBackoff = 50 * time.Millisecond
)

func (d *Driver) withoutFenceLabels(in map[string]string) map[string]string {
	out := maps.Clone(in)
	delete(out, d.Client.Labels().SpawnTokenLabel)
	delete(out, d.Client.Labels().ClaimEpochLabel)
	return out
}

func mergeLabels(a, b map[string]string) map[string]string {
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func (d *Driver) Inspect(ctx context.Context, b sandbox.Key) (sandbox.Status, error) {
	st, err := d.Client.InspectSandbox(ctx, string(b))
	if err != nil {
		return sandbox.Status{Phase: sandbox.PhaseUnknown}, err
	}
	if st.Phase == cluster.PhaseWorkspaceRefused {
		return statusOf(st), fmt.Errorf("%w: %s", sandbox.ErrWorkspaceRefused, st.Detail)
	}
	return statusOf(st), nil
}

func statusOf(st cluster.SandboxState) sandbox.Status {
	out := sandbox.Status{Since: st.Since, Detail: st.Detail, Holder: st.Fence, PodUID: st.PodUID}
	out.Schedule = scheduleOf(st)
	out.Restarts, out.LastTerminated, out.LastEnded = st.Restarts, terminatedOf(st.LastTerminated), terminatedOf(st.LastEnded)
	out.Progress = progressOf(st)
	switch {
	case !st.Found:
		out.Phase, out.Detail = sandbox.PhaseGone, string(st.Phase)
	case st.Exit != nil:
		out.Phase = sandbox.PhaseExited
		out.Exit = &sandbox.Exit{Code: int(st.Exit.Code), Classified: st.Exit.Message, Reason: st.Exit.Reason, Detail: st.Exit.Termination, At: st.Exit.At}
		out.Detail, out.Message = string(st.Phase), st.Detail
	case st.PodPhase == corev1.PodUnknown:
		out.Phase, out.Detail, out.Message = sandbox.PhaseUnknown, string(st.Phase), st.Detail
	case st.Ready:
		out.Phase, out.Detail = sandbox.PhaseRunning, ""
	default:
		out.Phase, out.Detail = phaseOf(st.Phase, st.Detail)
		if out.Phase == sandbox.PhaseUnknown {
			out.Detail = string(st.Phase)
		}
		if out.Phase == sandbox.PhasePending || out.Phase == sandbox.PhaseStarting || out.Phase == sandbox.PhaseUnknown {
			out.Message = st.Detail
		}
	}
	return out
}

func terminatedOf(t *cluster.Termination) *sandbox.Terminated {
	if t == nil {
		return nil
	}
	return &sandbox.Terminated{Code: int(t.Code), Reason: t.Reason, Message: t.Message, At: t.At}
}

// scheduleOf maps the telemetry classes of the scheduling events: stockout and
// existing capacity are outcomes; a wait is a substate.
func scheduleOf(st cluster.SandboxState) *sandbox.Schedule {
	sc := &sandbox.Schedule{Zones: st.Schedule.Zones, FailedZones: st.Schedule.FailedZones, Class: st.ScheduleClass, Pinned: st.Pinned}
	sc.Events = st.ScheduleEvents
	switch st.Schedule.Outcome {
	case "stockout":
		sc.Outcome = "stockout"
	case "existing_capacity":
		sc.Outcome = "scheduled"
	}
	if sc.Outcome == "" && st.Scheduled {
		sc.Outcome = "scheduled"
	}
	if st.Scheduling != nil {
		sc.Substate, sc.Message = st.Scheduling.Substate, st.Scheduling.Detail
	}
	if sc.Outcome == "" && sc.Class == "" && sc.Substate == "" && sc.Message == "" && len(sc.Zones) == 0 && len(sc.Events) == 0 && !sc.Pinned {
		return nil
	}
	return sc
}

func progressOf(st cluster.SandboxState) *sandbox.Progress {
	if st.Image == nil && len(st.Steps) == 0 && st.GoldenVolume == "" && st.Node == "" && st.DetachWait == nil {
		return nil
	}
	p := &sandbox.Progress{Volume: st.GoldenVolume, Node: st.Node, DetachWait: st.DetachWait}
	if st.Image != nil {
		p.Image = &sandbox.ImagePull{Pulling: st.Image.Pulling, Cached: st.Image.Cached, Streaming: st.Image.Streaming}
		if d := st.Image.PullDurationSeconds; d != nil {
			p.Image.Duration = time.Duration(*d * float64(time.Second))
		}
	}
	for _, s := range st.Steps {
		p.Steps = append(p.Steps, sandbox.Step{Name: string(s.Step), At: s.At})
	}
	return p
}

// phaseOf maps a spawn phase to a Phase. PhasePending and PhaseStarting carry a
// display key in Detail; the error phases keep the reason text.
func phaseOf(p cluster.SpawnPhase, detail string) (sandbox.Phase, string) {
	switch p {
	case cluster.PhaseProvisioning:
		return sandbox.PhasePending, string(p)
	case cluster.PhasePreparing, cluster.PhaseStarting, cluster.PhaseRestoringVolume:
		return sandbox.PhaseStarting, string(p)
	case cluster.PhaseReady:
		return sandbox.PhaseStarting, string(cluster.PhaseStarting)
	case cluster.PhaseImageError:
		return sandbox.PhaseImageError, detail
	case cluster.PhaseInitContainerError:
		return sandbox.PhaseInitError, detail
	case cluster.PhaseContainerCrashLoop:
		return sandbox.PhaseCrashLoop, detail
	}
	return sandbox.PhaseUnknown, ""
}

func (d *Driver) Delete(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	d.logWrite(ctx, "Delete", string(b))
	if err := d.deleteSandbox(ctx, b, f); err != nil {
		return err
	}
	d.ReleaseWarmDisk(ctx, b)
	return nil
}

func (d *Driver) agentClient() *agentclient.Client {
	d.agentOnce.Do(func() {
		d.agent = agentclient.New(agentclient.Config{Dial: d.Dial, Port: d.AgentPort, Naming: d.Client.Naming()})
	})
	return d.agent
}

func (d *Driver) Dial(ctx context.Context, b sandbox.Key, port int) (net.Conn, error) {
	dialer := &Dialer{
		Regions:  map[string]PodAddresser{d.Site: d.Client},
		RegionOf: func(context.Context, string) (string, error) { return d.Site, nil },
		Timeout:  d.DialTimeout,
	}
	return dialer.Dial(ctx, b, port)
}

func (d *Driver) List(ctx context.Context, kind sandbox.Kind) iter.Seq2[sandbox.Object, error] {
	switch kind {
	case sandbox.KindSandbox:
		return d.listSandboxes(ctx)
	case sandbox.KindEgress:
		return d.listEgress(ctx)
	case sandbox.KindBootSecret:
		return d.listBootSecrets(ctx)
	case sandbox.KindVolume:
		return d.listVolumes(ctx)
	case sandbox.KindTask:
		return d.listTasks(ctx)
	case sandbox.KindSnapshot:
		return d.listSnapshots(ctx)
	case sandbox.KindAttachment:
		return d.listAttachments(ctx)
	}
	return func(yield func(sandbox.Object, error) bool) { yield(sandbox.Object{}, errors.ErrUnsupported) }
}

func (d *Driver) listEgress(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		claims, err := d.Client.ListGatekeeperClaims(ctx)
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, c := range claims {
			if !yield(sandbox.Object{Kind: sandbox.KindEgress, Box: sandbox.Key(c.BoxID), Fence: c.Fence}, nil) {
				return
			}
		}
	}
}

func (d *Driver) listSandboxes(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		claims, err := d.Client.ListClaims(ctx)
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, info := range claims {
			id, err := d.boxIDFromSandboxName(info.Name)
			if err != nil {
				continue
			}
			epoch, _ := strconv.ParseUint(info.Labels[d.Client.Labels().ClaimEpochLabel], 10, 64)
			o := sandbox.Object{Kind: sandbox.KindSandbox, Box: sandbox.Key(id), Fence: sandbox.Fence{Epoch: epoch, Token: info.Labels[d.Client.Labels().SpawnTokenLabel]}, Workspace: sandbox.WorkspaceMode(info.Labels[d.Client.Labels().WorkspaceModeLabel])}
			if !yield(o, nil) {
				return
			}
		}
	}
}

func (d *Driver) Caps() sandbox.Caps {
	c := sandbox.Caps{Usage: driverUsage{d}, Repair: driverRepair{d}, Settle: driverSettle{d}, Placer: driverPlacer{d}, Pods: driverPods{d}}
	if d.Client.RunscProfile() {
		c.Pools, c.Parity, c.Prepull = driverPools{d}, runscParity{d}, driverPrepull{d}
	}
	if d.Client.SnapshotsConfigured() {
		c.Snapshots = driverSnapshots{d}
	}
	if d.PublicScheme != nil {
		c.PublicURL = driverPublicURL{d}
	}
	if d.AgentPort > 0 {
		c.Exec, c.Files, c.Filer = d.agentClient(), d.agentClient(), d.agentClient()
		if d.AgentSealed {
			c.Sealer = d.agentClient()
		}
	}
	return sandbox.NewCaps(c)
}

type driverPlacer struct{ d *Driver }

func (p driverPlacer) Arch(pl sandbox.Placement) string {
	return p.d.Client.EffectivePlacement(cluster.NodePlacement{ComputeClass: pl.Class, MachineFamily: pl.MachineFamily}).Arch()
}

type driverUsage struct{ d *Driver }

func (u driverUsage) Usage(ctx context.Context, b sandbox.Key) (sandbox.Resources, error) {
	name, err := u.d.name(b)
	if err != nil {
		return sandbox.Resources{}, err
	}
	used, ok, err := u.d.Client.PodMemoryUsageBytes(ctx, name)
	if err != nil {
		return sandbox.Resources{}, err
	}
	if !ok {
		return sandbox.Resources{}, fmt.Errorf("%w for %s", errNoUsageSample, b)
	}
	return sandbox.Resources{MemoryBytes: used}, nil
}

func (d *Driver) volumeRef(v sandbox.Volume) (string, error) {
	if v.Site() != d.Site {
		return "", fmt.Errorf("kube: volume %s/%s belongs to another site than %q", v.Site(), v.Ref(), d.Site)
	}
	return v.Ref(), nil
}

func (d *Driver) EnsureVolume(ctx context.Context, spec sandbox.VolumeSpec) (sandbox.Ensured, error) {
	if spec.Workspace != nil {
		return d.ensureWorkspace(spec)
	}
	if !spec.Existing.IsZero() && spec.Hints["attachment"] == "true" {
		return d.volumeHolder(ctx, spec)
	}
	d.logWrite(ctx, "EnsureVolume", string(spec.Box))
	if h := spec.Hints["import"]; h != "" && !spec.Existing.IsZero() {
		return d.importVolume(ctx, spec, h)
	}
	if !spec.Existing.IsZero() && spec.Hints["export"] == "true" {
		return d.exportVolume(ctx, spec)
	}
	if !spec.From.IsZero() && spec.Hints["golden"] == "true" {
		return d.goldenRestore(ctx, spec)
	}
	if !spec.From.IsZero() {
		return d.restoreVolume(ctx, spec)
	}
	if !spec.Existing.IsZero() && slices.Contains([]string{"true", "detached", "source"}, spec.Hints["relocate"]) {
		return d.relocatableVolume(ctx, spec)
	}
	if !spec.Existing.IsZero() {
		return d.confirmVolume(ctx, spec)
	}
	name, err := d.name(spec.Box)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	v, pin, hit, err := d.ensureNewVolume(ctx, spec, name)
	if err != nil {
		return sandbox.Ensured{}, err
	}
	return sandbox.Ensured{Volume: v, Pin: pin, WarmHit: hit, Outcome: d.recordOutcome(ctx, spec, name)}, nil
}

func (d *Driver) ensureNewVolume(ctx context.Context, spec sandbox.VolumeSpec, name string) (sandbox.Volume, *sandbox.CreationPin, bool, error) {
	sizeGiB := int(max((spec.Size+gib-1)/gib, 1))
	claiming := spec.Hints["warm_disk"] == "true"
	hit := false
	if claiming {
		hit = d.claimWarmDisk(ctx, spec, name, sizeGiB)
	}
	pin, err := d.Client.EnsureDiskPinned(ctx, name, sizeGiB, spec.StorageClass, spec.Fence)
	if err != nil {
		return sandbox.Volume{}, nil, false, err
	}
	if !claiming {
		if err := d.confirmWarmDisk(ctx, spec, name, sizeGiB); err != nil {
			return sandbox.Volume{}, nil, false, err
		}
	}
	return sandbox.NewVolume(d.Site, name), pin, hit, nil
}

const gib = int64(1) << 30

func (d *Driver) DeleteVolume(ctx context.Context, v sandbox.Volume, f sandbox.Fence) error {
	if v.IsWorkspace() {
		return d.deleteWorkspace(ctx, v)
	}
	d.logWrite(ctx, "DeleteVolume", v.Ref())
	ref, err := d.volumeRef(v)
	if err != nil {
		return err
	}
	if cluster.IsColdDisk(ref) {
		if !sandbox.Acts(sandbox.Fence{}, f, sandbox.ForDelete) {
			return fmt.Errorf("%w: cold disk %s with an unprovable caller", sandbox.ErrFenced, ref)
		}
		err := d.Client.DeleteColdDisk(ctx, ref)
		if errors.Is(err, cluster.ErrColdDiskBound) {
			return fmt.Errorf("%w: %w", sandbox.ErrInUse, err)
		}
		return err
	}
	users, err := d.Client.DiskUsers(ctx, ref)
	if err != nil {
		return err
	}
	if len(users) > 0 {
		return fmt.Errorf("%w: %s is mounted by pod %s", sandbox.ErrInUse, ref, users[0].Pod)
	}
	node, err := d.Client.DiskAttachmentNode(ctx, ref)
	if err != nil {
		return err
	}
	if node != "" {
		return fmt.Errorf("%w: %s is still attached to node %s", sandbox.ErrInUse, ref, node)
	}
	return d.Client.DeleteDisk(ctx, ref, f)
}

func (d *Driver) DeletePinned(ctx context.Context, p sandbox.Pin, f sandbox.Fence) error {
	d.logWrite(ctx, "DeletePinned", p.Volume.Ref())
	if _, err := d.volumeRef(p.Volume); err != nil {
		return err
	}
	if cluster.IsRestorePin(p) {
		return d.Client.DeleteRestorePinned(ctx, p, f)
	}
	if cluster.IsRelocatePin(p) {
		return d.Client.DeleteRelocatePinned(ctx, p, f)
	}
	return d.Client.DeletePinned(ctx, p, f)
}

func (d *Driver) listVolumes(ctx context.Context) iter.Seq2[sandbox.Object, error] {
	return func(yield func(sandbox.Object, error) bool) {
		claims, err := d.Client.ListDiskClaims(ctx)
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, c := range claims {
			o := sandbox.Object{Kind: sandbox.KindVolume, Box: sandbox.Key(c.BoxID), Volume: sandbox.NewVolume(d.Site, c.Name), Fence: c.Fence, Since: c.Created, Adopted: c.Anchored}
			if !yield(o, nil) {
				return
			}
		}
		cold, err := d.Client.ListColdDisks(ctx, "")
		if errors.Is(err, cluster.ErrComputeNotConfigured) {
			return
		}
		if err != nil {
			yield(sandbox.Object{}, err)
			return
		}
		for _, c := range cold {
			id, _ := d.boxIDFromColdName(c.Name)
			o := sandbox.Object{Kind: sandbox.KindVolume, Box: sandbox.Key(id), Volume: sandbox.NewVolume(d.Site, c.Name), Since: c.Created}
			if c.Snapshot != "" {
				o.Source = sandbox.NewSnapshot(d.Site, c.Snapshot)
			}
			if !yield(o, nil) {
				return
			}
		}
	}
}
func (d *Driver) EnsureEgress(ctx context.Context, b sandbox.Key, f sandbox.Fence, spec sandbox.EgressSpec) (sandbox.Egress, error) {
	d.logWrite(ctx, "EnsureEgress", string(b))
	if _, err := d.name(b); err != nil {
		return sandbox.Egress{}, err
	}
	tmpl, err := spec.Template()
	if err != nil {
		return sandbox.Egress{}, err
	}
	addr, err := d.Client.EnsureGatekeeperTemplate(ctx, string(b), tmpl, spec.Env, f)
	return sandbox.Egress{Addr: addr}, err
}

// AdmitBox writes the ingress rule of the existing companion of b, for a box that
// started before the driver wrote such rules.
func (d *Driver) AdmitBox(ctx context.Context, b sandbox.Key) error {
	return d.Client.AdmitBox(ctx, string(b))
}

// AdmitEgressClient lets the pod that client names (Created.EgressClient or
// JJPool.EgressClient) reach the companion of b. Call it after EnsureEgress.
func (d *Driver) AdmitEgressClient(ctx context.Context, b sandbox.Key, client string, f sandbox.Fence) error {
	d.logWrite(ctx, "AdmitEgressClient", string(b))
	return d.Client.AdmitEgressClient(ctx, string(b), client, f)
}

func (d *Driver) EgressReady(ctx context.Context, b sandbox.Key, spec sandbox.EgressSpec) (bool, error) {
	tmpl, err := spec.Template()
	if err != nil {
		return false, err
	}
	return d.Client.GatekeeperReady(ctx, string(b), tmpl)
}

func (d *Driver) DeleteEgressAndWait(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	d.logWrite(ctx, "DeleteEgressAndWait", string(b))
	waiter, ok := d.Client.(interface {
		DeleteGatekeeperAndWait(ctx context.Context, boxID string, f sandbox.Fence) error
	})
	if !ok {
		return d.Client.DeleteGatekeeper(ctx, string(b), f)
	}
	return waiter.DeleteGatekeeperAndWait(ctx, string(b), f)
}

func (d *Driver) DeleteEgress(ctx context.Context, b sandbox.Key, f sandbox.Fence) error {
	d.logWrite(ctx, "DeleteEgress", string(b))
	return d.Client.DeleteGatekeeper(ctx, string(b), f)
}

func (d *Driver) logWrite(ctx context.Context, op, subject string) {
	d.logger().InfoContext(ctx, "driver write", "site", d.Site, "op", op, "subject", subject)
}

func (d *Driver) logger() *slog.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return slog.Default()
}

type driverRepair struct{ d *Driver }

// Repair deletes replace Leases that no Create has counted into for a day.
func (r driverRepair) Repair(ctx context.Context) (time.Duration, error) {
	_, leaseErr := r.d.Client.RepairReplaceLeases(ctx, cluster.ReplaceLeaseIdleAfter)
	return repairInterval, errors.Join(leaseErr, r.reclaimWarmDisks(ctx), r.releaseStrandedPlaceholders(ctx), r.sweepOwnerlessWarmDisks(ctx))
}

// warmDiskClaimMaxAge is how long a claim may stay unconfirmed. A normal spawn confirms within the 15 s bind
// timeout; the rest is headroom for a slow first spawn attempt.
const warmDiskClaimMaxAge = 10 * time.Minute

// reclaimWarmDisks releases claimed warm-disk volumes that no spawn confirmed. An unconfirmed claim keeps its volume
// on Retain and its placeholder pod alive, which leaks cost and a pool slot. A claim with no time is never released.
func (r driverRepair) reclaimWarmDisks(ctx context.Context) error {
	claimer, ok := r.d.Client.(cluster.WarmDiskClaimer)
	if !r.d.warmDiskOn() || !ok {
		return nil
	}
	claimed, err := claimer.ListClaimedWarmDiskPVs(ctx)
	if err != nil {
		return err
	}
	now := clock.Or(r.d.Clock).Now()
	for _, pv := range claimed {
		if pv.ClaimedAt.IsZero() || now.Sub(pv.ClaimedAt) < warmDiskClaimMaxAge {
			continue
		}
		if err := claimer.ReleaseWarmDiskClaim(ctx, pv.PVName); err != nil {
			r.d.logger().Warn("warmdisk: release stale claim failed", "site", r.d.Site, "pv", pv.PVName, "box_id", pv.BoxID, "claimed_at", pv.ClaimedAt, "error", err.Error())
			continue
		}
		r.d.logger().Info("warmdisk: released a stale, never-confirmed claim", "site", r.d.Site, "pv", pv.PVName, "box_id", pv.BoxID, "claimed_at", pv.ClaimedAt, "age", now.Sub(pv.ClaimedAt))
	}
	return nil
}

const repairInterval = time.Hour

var errNoUsageSample = errors.New("kube: no usage sample")

func (d *Driver) sandboxName(boxID string) (string, error) {
	return d.Client.Naming().SandboxName(sandbox.Key(boxID))
}

func (d *Driver) boxIDFromSandboxName(name string) (string, error) {
	k, err := d.Client.Naming().KeyFromSandboxName(name)
	return string(k), err
}

func (d *Driver) boxIDFromColdName(name string) (string, error) {
	k, err := d.Client.Naming().KeyFromColdName(name)
	return string(k), err
}
