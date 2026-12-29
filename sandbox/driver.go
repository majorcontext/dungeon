package sandbox

import (
	"context"
	"fmt"
	"iter"
	"net"
	"net/url"
	"strings"
	"time"

	"go.majorcontext.com/dungeon/sandbox/vocab"
)

// HTTPProbe is the readiness probe of a sandbox: an HTTP GET of Path on Port. A zero Port means no probe.
type HTTPProbe struct {
	Port int
	Path string
}

// A Driver runs sandboxes, tasks, volumes and per-box egress on one site.
// Methods are safe for concurrent use. A method that cannot prove a fact
// returns an error or PhaseUnknown; it never guesses.
type Driver interface {
	// Create starts the box's sandbox. Ownership follows Classify: self returns
	// the live sandbox unchanged; earlier is replaced, and Create waits until
	// it cannot write before checking exclusive attach; later or unprovable
	// fails with ErrSuperseded. Created.Volume is the durable volume mounted;
	// it differs from Spec.Volume when the driver adopted a pooled replica.
	Create(ctx context.Context, spec Spec) (Created, error)

	// Inspect reports the box's sandbox from provider state only; it makes no call into the box.
	Inspect(ctx context.Context, box Key) (Status, error)

	// Delete removes the box's sandbox if Classify reports self or earlier,
	// removing exactly the object version it classified. It returns after the
	// sandbox cannot write, and fails if that cannot be proven. It never
	// removes volumes. A missing sandbox is not an error. A later or
	// unprovable owner fails with ErrFenced.
	Delete(ctx context.Context, box Key, f Fence) error

	RaiseFence(ctx context.Context, box Key, f Fence) (gone bool, err error)

	// Dial connects to a port of the box's sandbox. Failures wrap ErrUnreachable.
	Dial(ctx context.Context, box Key, port int) (net.Conn, error)

	// RunTask starts a run-to-exit task. It is idempotent on (Box, Name,
	// Fence.Token) while that task runs or has succeeded; a failed task under
	// the same token runs again.
	RunTask(ctx context.Context, spec TaskSpec) error
	TaskStatus(ctx context.Context, box Key, name, token string) (Status, error)
	DeleteTask(ctx context.Context, box Key, name string, f Fence) error

	// EnsureVolume returns a volume:
	//   Existing set: confirm exactly it, never create; ErrVolumeMissing if absent or terminating. Ensured.Bound reports whether the provider has bound storage to it, and Ensured.Pin is its creation pin while it is an unbound golden restore, Ensured.Outcome the golden outcome the volume records ("used", "fallback:<reason>" or empty) and Ensured.Created the time the provider created it. It creates nothing and waits for nothing.
	//   Existing set with the hint attachment=true: Ensured.Node is the node that a provider attachment pins the volume to, empty when none.
	//   Existing set with the hint relocate=true (and the hint avoid_zones, storage class): the volume must be a never-attached restore that another zone can take, else ErrNotRelocatable. Ensured.Pin is the relocation pin that authorizes DeletePinned of the volume, Ensured.Source its snapshot and Ensured.Avoid the zones a new restore must skip.
	//   Existing set with the hint export=true: the provider disk outlives a delete of the volume, and Ensured.Handle and Ensured.Zones name it and its zones; with the hint import=<Handle> of an export at another site, and Existing the volume of the same ref at this site: that volume binds to the disk (ErrExistingMismatch when it is bound to another disk, ErrVolumeMissing when the disk is absent, ErrInUse while a node holds the disk). A driver or a volume that moves no disk fails errors.ErrUnsupported.
	//   From set with the hint golden=true: From is a golden VolumeSnapshot; the volume is created as its restore and confirmed by reading it back. Ensured.Outcome is "used". A restore that persists no source fails ErrGoldenDataSourceNotPersisted, and one that persists another snapshot fails ErrGoldenSnapshotGenerationMismatch.
	//   Neither, with the hint golden_outcome=<fallback:reason>: the volume is the box's create-time volume and the driver records the outcome on it; Ensured.Outcome echoes it.
	//   From set: restore it; an existing volume not restored from From fails with ErrExistingMismatch; a volume of the restored name that is terminating fails with ErrVolumeTerminating. An Existing equal to the restored volume replaces nothing.
	//   Workspace set (Existing and From zero): a virtual workspace of one commit of a repository. The driver chooses a mode and reports it in Ensured.Workspace, with the workspace volume; it creates no disk. A spec the driver cannot serve fails ErrWorkspaceInvalid, and a driver without virtual workspaces returns errors.ErrUnsupported.
	//   Neither: the box's create-time volume, created if absent; the result carries a CreationPin.
	//   A call with a Fence stamps a volume it creates and raises the stamp of one it takes, when that stamp is absent or at a lower epoch.
	//   It never lowers a stamp: a call below it fails ErrFenced.
	EnsureVolume(ctx context.Context, spec VolumeSpec) (Ensured, error)

	// DeleteVolume removes v if Classify allows. It fails with ErrInUse while attached,
	// and never removes a volume a provider binding still holds.
	DeleteVolume(ctx context.Context, v Volume, f Fence) error
	// DeletePinned removes the volume exactly as pinned: same object identity
	// and not attached since the pin was taken. Otherwise ErrFenced. A
	// CreationPin also requires that the volume was never attached or bound.
	DeletePinned(ctx context.Context, p Pin, f Fence) error

	// EnsureEgress runs the box's gatekeeper companion (per-box only).
	EnsureEgress(ctx context.Context, box Key, f Fence, spec EgressSpec) (Egress, error)
	// EgressReady reports whether the companion runs the template of spec,
	// with every pod of an earlier template gone.
	EgressReady(ctx context.Context, box Key, spec EgressSpec) (bool, error)
	DeleteEgress(ctx context.Context, box Key, f Fence) error
	DeleteBootSecret(ctx context.Context, box Key, f Fence) error

	// List yields objects of one kind with a per-object error, so one bad
	// object does not stop a reaper pass. Pool replicas have a zero Box; the driver
	// labels an adopted object atomically with the claim, so an adopted object always has its Box.
	List(ctx context.Context, kind Kind) iter.Seq2[Object, error]

	Caps() Caps
}

// Registry maps a site, the config region key, to its Driver.
type Registry interface {
	Sites() []string
	Driver(site string) (Driver, error)
}

type Spec struct {
	Box   Key
	Fence Fence
	Image string // digest-pinned; drivers refuse tags
	// RuntimeFrom, when set, is the digest-pinned runtime image whose runtime files are copied into a sandbox whose Image is foreign.
	RuntimeFrom string
	Command     []string // empty runs the image's own entrypoint
	Size        vocab.SizeClass
	// EphemeralStorageMiB is the sandbox's ephemeral-storage request and limit; zero selects the driver default.
	EphemeralStorageMiB int
	Env                 map[string]string // non-secret
	Boot                Secret            // BootConfig JSON at <Runtime.RunDir>/boot.json
	// BootEnvNames lists the env names that Boot carries; the driver leaves their durable defaults out of Env.
	BootEnvNames []string
	Volume       Volume    // the row's stored volume
	Diskless     bool      // no persistent volume: the data directory is scratch space that a wake empties; Volume stays zero
	Workspace    Workspace // the virtual workspace that EnsureVolume returned; zero for a box that clones its repository
	Ports        []int
	Labels       map[string]string
	Placement    Placement
	Egress       Egress // from EnsureEgress
	Source       string
	// Adopt asks for the adoption branch only: a first spawn takes a parked replica, or Create reports a miss and creates nothing.
	Adopt bool
	// CompanionOnly names a restricted mode and limits the egress of the sandbox to the pods of that mode of
	// its own gatekeeper companion. Create with Adopt then reports a miss, since a pooled replica was started
	// under the pool's wider egress.
	CompanionOnly string
	// NoPublicEgress leaves the rule to public addresses out of the egress policy of the sandbox, and public
	// nameservers out of a pod that Create starts. The driver's own peers stay, such as the gatekeeper companion
	// and the site nameserver. An adopted replica keeps the nameservers it started with, and the policy refuses
	// the public ones.
	NoPublicEgress bool
	// Disposable says that nothing in the sandbox outlives it, so a pod that Create starts gets 1 second to stop.
	// An adopted replica keeps the grace it started with.
	Disposable bool
}

type Placement struct {
	Arch          string // required
	Class         string
	MachineFamily string
	Hints         map[string]string // driver-specific; unknown keys ignored
}

type TaskSpec struct {
	Box     Key
	Name    string // "archive-export", "teardown"
	Fence   Fence
	Image   string
	Command []string
	Mounts  []Volume // mounted read-only
	// Workspace is a virtual workspace that the task reads at WorkspacePath; the task cannot change it.
	Workspace Workspace
	// Extra mounts more virtual workspaces read-only, each at its own path. It needs Workspace, and MaxExtraWorkspaces bounds it.
	Extra    []WorkspaceAt
	Boot     Secret
	Egress   Egress
	Deadline time.Duration // the driver stops the task after it
	// Class runs the task only where a sandbox of this size class runs. Empty runs it wherever the driver runs tasks. A driver refuses a class it does not know.
	Class vocab.SizeClass

	CPUMillis, MemoryMiB, EphemeralGiB int
}

// Ensured is the answer of EnsureVolume. Pin is set when the call created or restored the volume, and for an Existing volume that is an unbound golden restore. WarmHit is set by a create-time call with the hint warm_disk that claimed a warm disk. Bound, Outcome and Created are set for an Existing volume; Outcome is also set by a golden restore and by a call with the hint golden_outcome.
type Ensured struct {
	Volume    Volume
	Pin       *CreationPin
	Bound     bool
	WarmHit   bool     // the hint warm_disk claimed the pre-attached disk of a warm pool placeholder
	Source    Snapshot // relocation read: the snapshot the volume was restored from
	Avoid     []string // relocation read: the zones a new restore must skip
	Exhausted bool
	Node      string    // attachment read: the node a provider attachment pins the volume to; empty when none
	Outcome   string    // golden outcome: "used", "fallback:<reason>" or empty
	Created   time.Time // Existing only: when the provider created the volume
	Handle    string    // export read: the provider disk of Existing, which an import at another site takes
	Zones     []string  // export, import and snapshot restore: the zones that can attach the disk
	// Workspace is set by a call with VolumeSpec.Workspace: the workspace volume, the mode the driver chose, and the repository commit.
	Workspace Workspace
}

type Created struct {
	Volume               Volume
	Adopted              bool
	Agent                AgentAccess // pool access of an adopted replica; zero otherwise
	Sandbox, Pool, Image string
	Workspace            string
	// EgressClient names the pod of an adopted replica to AdmitEgressClient; empty when it has no such label.
	EgressClient string
}

// AgentAccess is what a caller needs to reach an agent: the SHA-256 of the
// server's SubjectPublicKeyInfo, the bearer token and the claim epoch that the call presents.
type AgentAccess struct {
	Pin   [32]byte
	Token Secret
	Epoch uint64
}

type VolumeSpec struct {
	Box          Key
	Fence        Fence
	Workspace    *WorkspaceSpec // asks for a virtual workspace volume; Existing, From and Size stay zero
	Existing     Volume         // the row's volume; with From, the volume the restore replaces
	From         Snapshot       // restore source; requires Caps().Snapshots
	Size         int64          // zero with Existing and no From; with From, the least size
	StorageClass string         // empty selects the driver's fleet class
	// confirm_absent=true requires ErrVolumeTerminating for a terminating Existing volume.
	Hints map[string]string // other preferences may be ignored; keys: attachment ("true": read the holder node of Existing), relocate ("true": read the relocation of Existing), avoid_zones (comma-separated), size_class, warm_disk ("true" tries a warm pool disk of size_class first), golden ("true": From is a golden VolumeSnapshot), golden_outcome (the outcome to record on a create-time volume), export ("true": keep the provider disk of Existing when its objects go, and read Handle and Zones), import (the Handle of an export at another site: bind Existing, a volume of this site, to that disk)
}

// EgressSpec is what EnsureEgress needs to run the box's companion.
type EgressSpec struct {
	CacheOnly bool
	// MLDSA asks for the companion template that serves ML-DSA leaves. Set it only
	// when the box that this companion serves received the ML-DSA root.
	MLDSA bool
	// Restricted names a restricted companion mode that the client registers. It wins over CacheOnly and MLDSA,
	// and never falls back to another template.
	Restricted string
	// Env is the caller-defined configuration of the companion. The companion builder sets each key that its
	// template names as an env var, and ignores the others. A value from SecretRef sets the var from a Secret
	// key instead of a literal.
	Env map[string]string
}

// CompanionTemplate names the pod template and config that a companion is built from. A value other than
// the three constants names a restricted mode.
type CompanionTemplate string

const (
	CompanionDefault   CompanionTemplate = ""
	CompanionCacheOnly CompanionTemplate = "cache-only"
	CompanionMLDSA     CompanionTemplate = "mldsa"
)

// Restricted reports whether t names a restricted mode.
func (t CompanionTemplate) Restricted() bool {
	return t != CompanionDefault && t != CompanionCacheOnly && t != CompanionMLDSA
}

// Template returns the companion template that the spec selects. Restricted wins, then CacheOnly. A Restricted
// mode that names a built-in template fails with ErrRestrictedUnavailable.
func (s EgressSpec) Template() (CompanionTemplate, error) {
	switch {
	case s.Restricted != "":
		if !CompanionTemplate(s.Restricted).Restricted() {
			return "", fmt.Errorf("%w: mode %q names a built-in template", ErrRestrictedUnavailable, s.Restricted)
		}
		return CompanionTemplate(s.Restricted), nil
	case s.CacheOnly:
		return CompanionCacheOnly, nil
	case s.MLDSA:
		return CompanionMLDSA, nil
	}
	return CompanionDefault, nil
}

const secretRefPrefix = "secretKeyRef:"

// SecretRef returns the Env value that makes the companion read the var from the key of a Secret.
func SecretRef(name, key string) string { return secretRefPrefix + name + "/" + key }

// ParseSecretRef returns the Secret name and key of an Env value that SecretRef made.
func ParseSecretRef(v string) (name, key string, ok bool) {
	ref, ok := strings.CutPrefix(v, secretRefPrefix)
	if !ok {
		return "", "", false
	}
	name, key, ok = strings.Cut(ref, "/")
	return name, key, ok && name != "" && key != ""
}

// Egress is the box's gatekeeper companion address.
type Egress struct{ Addr string }

type Kind int

const (
	KindSandbox Kind = iota + 1
	KindTask
	KindVolume
	KindSnapshot
	KindEgress
	KindBootSecret
	KindAttachment // a volume that a provider attachment pins to a node; Object.Volume, Box, Node, NodePresent and NodeSeen
)

type Phase int

const (
	PhaseUnknown  Phase = iota
	PhasePending        // accepted, not scheduled
	PhaseStarting       // scheduled; Detail says pulling, restoring volume, preparing
	PhaseRunning        // the provider reports the process running; readiness is lifecycle's agent check
	PhaseImageError
	PhaseInitError
	PhaseCrashLoop
	PhaseExited // see Exit
	PhaseGone   // proven absent, and no replace in flight
)

type Status struct {
	Phase    Phase
	Exit     *Exit
	Detail   string // display key for the spawn UI
	Holder   Fence  // the fence of the claim that holds the sandbox; zero when none
	Message  string // provider text beside the Detail key of a Pending, Starting, Exited, Gone or Unknown status; empty when none
	Schedule *Schedule
	Lifetime time.Time // provider-imposed end; zero means none
	Since    time.Time
	Progress *Progress // spawn progress a provider observes; nil when it observes none
	PodUID   string    // the identity of the pod that serves the sandbox; empty when none

	Restarts       int32       // how often a container of a live pod has started again; zero when none
	LastTerminated *Terminated // how that container last ended; nil when it never restarted or the pod has no record
	// LastEnded is how a pod that is gone last ended, read from the pod's events: Reason is one of
	// "Evicted", "Preempted", "TaintManagerEviction" (a pending eviction that was cancelled does not
	// count) or "NodeShutdown" (the node of the pod shut down: a node upgrade, repair or scale-down).
	// NodeShutdown needs events get/list in the "default" namespace, where Kubernetes records node
	// events; without it the result is as if no node event existed.
	// The newest such event is chosen by pod name,
	// and the name is reused across starts, so the event can belong to an older pod: compare At with
	// the start of your own claim before you trust it. Best effort: nil when no such event is left
	// and when the events could not be read.
	LastEnded *Terminated
}

// Terminated is how a container or a pod ended. At is zero when the provider does not know when.
type Terminated struct {
	Code    int
	Reason  string
	Message string
	At      time.Time
}

// Progress is the spawn progress that a provider observes. Every field is
// absent at its zero value.
type Progress struct {
	Image      *ImagePull // nil until the sandbox has a pod
	Steps      []Step     // chronological provider milestones
	Volume     string     // restore outcome of a golden-sourced volume: "used", "fallback:<reason>" or ""
	Node       string     `json:"-"`
	DetachWait *Window    `json:"-"`
}

// Window is the time from From to To.
type Window struct {
	From, To time.Time
}

type ImagePull struct {
	Pulling  bool
	Cached   bool          // the container runs and no pull was seen
	Duration time.Duration // zero means unknown or still pulling

	Streaming bool
}

type Step struct {
	Name string
	At   time.Time
}

type Exit struct {
	Code       int
	Classified string    // the box's classified prefix
	Reason     string    // provider reason: "Evicted", "OOMKilled", "ProviderTimeout", "DeadlineExceeded"
	Detail     string    // the provider's one-line account of why the sandbox ended; empty when it gives none
	At         time.Time // when the container ended; zero when the provider does not know
	NoStatus   bool
}

type Schedule struct {
	Outcome     string // "scheduled", "stockout", "quota"
	Zones       []string
	FailedZones []string `json:"-"`
	Substate    string   // an opaque display key; empty when none
	Message     string   // the latest scheduler message; empty when none

	Class  string
	Events []ScheduleEvent
	Pinned bool
}

// The values of Schedule.Class.
const (
	ScheduleOutcomeExistingCapacity = "existing_capacity"
	ScheduleOutcomeTriggeredScaleUp = "triggered_scale_up"
	ScheduleOutcomePreemptionOrWait = "preemption_or_wait"
	ScheduleOutcomeUnknown          = "unknown"
	// Stockout outranks every other value: GCE refused the capacity.
	ScheduleOutcomeStockout = "stockout"
)

const MaxScheduleEvents = 20

type ScheduleEvent struct {
	Reason  string
	Message string
	At      time.Time
}

type Object struct {
	Kind        Kind
	Box         Key
	Name        string // task name
	Volume      Volume
	Snapshot    Snapshot
	Source      Snapshot // for a volume restored from a snapshot, that snapshot
	Fence       Fence
	Since       time.Time
	Ready       bool          // snapshot: the provider reports it complete
	Node        string        // attachment: the node the provider pins Volume to
	NodePresent bool          // attachment: Node still exists at the provider
	NodeSeen    time.Time     // attachment: when Node last reported alive; zero when unknown
	Adopted     bool          // volume: a pool replica disk that the box adopted, besides its own disk
	Bytes       int64         // snapshot: stored size
	Workspace   WorkspaceMode // sandbox: the mode of the virtual workspace it serves; empty when it has none
}

// Caps lists optional capabilities; a nil field is absent. Build it with NewCaps.
type Caps struct {
	Snapshots SnapshotCap // nil: hibernate keeps the volume; archive exports without a snapshot
	Pools     Reconciler  // nil: no pools; internal/capacity orchestrates, the driver owns the provider objects
	Repair    Repairer    // provider maintenance that is not a pool
	Settle    Settler
	Usage     UsageReader
	PublicURL URLPublisher
	Placer    Placer     // the architecture that a placement runs; every driver reports it
	Parity    Parity     // nil: nothing to compare, so the site is never excluded
	Prepull   Prepuller  // nil: no images to warm, so the site is skipped
	Exec      Execer     // nil: the driver cannot reach inside a sandbox
	Files     FileReader // nil: the driver cannot read a named file of a sandbox
	Filer     Filer      // nil: the driver cannot work on a path inside a sandbox
	Sealer    Sealer     // nil: the driver cannot write a file that the box user cannot change
	Pods      PodLister  // nil: the driver cannot list its pods with their state
}

// A Parity checks what the provider of a site offers against what the control plane needs. A read failure
// is reported as Incomplete, never as a mismatch.
type Parity interface {
	Check(ctx context.Context) (Verdict, error)
}

// Verdict is the outcome of one Check. A mismatched site is excluded from placement and from the golden pools.
type Verdict struct {
	Mismatch   bool
	Incomplete bool // a read failed, so a clean result is not proof
}

// A Prepuller keeps images present on the nodes of a site, so a box starts without a pull.
type Prepuller interface {
	MaxImages() int
	// Prepull makes the set of want the set kept; an image that want does not list is pruned.
	Prepull(ctx context.Context, want PrepullDesired) (PrepullResult, error)
	// Joins signals each time a node that a box can run on joins; the channel closes when ctx ends or the watch fails.
	Joins(ctx context.Context) (<-chan struct{}, error)
}

type PrepullDesired struct{ Images []PrepullImage }

type PrepullImage struct{ Label, Ref string }

// PrepullResult counts one Prepull; Errors are per-image failures, which a caller reports and never returns.
type PrepullResult struct {
	Ensured, Pruned, Errors int
	Forbidden               bool // a failure was a permission denial that retrying does not fix
}

// A Placer reports the CPU architecture ("arm64" or "amd64") that the nodes of a placement run; the zero Placement selects the site's own nodes.
type Placer interface {
	Arch(p Placement) string
}

type SnapshotCap interface {
	// Snapshot fails ErrInUse while a node holds v (the caller waits for the detach), is idempotent on f.Token, never returns
	// another token's snapshot, and returns only a READY snapshot
	// of the same source. The Pin authorizes the volume's delete in the same run.
	Snapshot(ctx context.Context, v Volume, f Fence) (Snapshot, Pin, error)
	DeleteSnapshot(ctx context.Context, s Snapshot, f Fence) error
	SnapshotSize(ctx context.Context, s Snapshot) (int64, error)
}

// A Settler learns that the lifecycle first saw a sandbox Running; advisory, idempotent, a failure never fails the spawn.
type Settler interface {
	Settle(ctx context.Context, box Key) error
}

// A Reconciler maintains provider-only pools. It never deletes a replica that Create adopted.
type Reconciler interface {
	// Reconcile moves the pools of the site toward want, one step for each pool, and is idempotent.
	// A pool that want does not name is not managed. next is the earliest time that a pool wants another call; zero means none.
	// The error joins the errors of the pools; one failing pool does not stop the others.
	Reconcile(ctx context.Context, want PoolsDesired) (next time.Duration, err error)
	// RetireReplica deletes one unadopted replica of a golden pool; deleted is false when a box adopted it or it is gone.
	RetireReplica(ctx context.Context, pool, replica string) (deleted bool, err error)
	// FreePlaceholder deletes one placeholder of the node pools, preferred first, that a replica of class could take the room of.
	FreePlaceholder(ctx context.Context, pools []string, class vocab.SizeClass) (freed bool, err error)
	// PoolStatus reads the health of each named pool, or lists every pool of the site with its Target when it gets no refs; a pool that does not exist is absent from the answer.
	PoolStatus(ctx context.Context, pools ...PoolRef) (PoolStatus, error)
}

// PoolsDesired is what capacity wants of the pools of one site.
type PoolsDesired struct {
	Nodes  []NodeTarget
	Golden []GoldenTarget
	// Remove names pools to delete once they are drained; a pool that still holds an adopted replica stays.
	Remove []string
}

// NodeTarget is a pool of placeholders that keeps nodes warm. Replicas 0 drains it by deleting it.
type NodeTarget struct {
	Name      string // the name that PoolStatus reports
	Class     vocab.SizeClass
	Shape     vocab.Shape
	Replicas  int
	Image     string // digest-pinned placeholder image
	ZoneCount int    // zones that the pool covers; zero means no coverage rule
	DiskGiB   int    // blank volume that each placeholder attaches during warm-up; zero means none
}

// GoldenTarget is a pool of replicas that restore a golden snapshot and that a box can adopt. Replicas 0 drains it.
type GoldenTarget struct {
	Name       string // the name that PoolStatus reports
	Repo, Arch string
	Class      vocab.SizeClass
	Replicas   int
	Image      string   // digest-pinned box image of each replica
	Snapshot   Snapshot // the golden snapshot that each replica restores
	DiskGiB    int
	Env        map[string]string // durable-storage env that the parked template carries
	JJ         *JJPool
}

type JJPool struct {
	Repo, Commit, Owner string
	Layers              string
	// EgressClient is the label value that the pod of the replica will carry; the driver sets it for PoolEgress.Open.
	EgressClient string
}

type PoolEgress interface {
	Open(ctx context.Context, replica string, pool JJPool) (env map[string]string, err error)
	Release(ctx context.Context, replica string) error
}

type PoolWorkspaces interface {
	Open(ctx context.Context, workspace, owner, repo string, epoch uint64) error
}

// PoolRef names a pool; Golden selects the golden pool reading, with its replicas.
type PoolRef struct {
	Name   string
	Golden bool
}

// PoolStatus maps a pool name to its health.
type PoolStatus map[string]PoolHealth

// PoolHealth is the health of one pool. Err scopes a failed read to the pool.
type PoolHealth struct {
	Target, Ready int
	Healthy       bool
	Drift         string // a fixed classification, never a raw provider error
	Pods          []PoolPod
	Replicas      []PoolReplica
	Err           error
}

type PoolPod struct {
	Name, Phase, Node, Image string
	ShapeMatches             bool
}

type PoolReplica struct {
	Name, Image, Restored string
	Bound, Running        bool
	Unschedulable         bool
	ShapeDrift            bool
	Created               time.Time
}

// A Repairer does provider maintenance that needs no store.
type Repairer interface {
	Repair(ctx context.Context) (next time.Duration, err error)
}

type Resources struct{ CPUMilli, MemoryBytes int64 }

type UsageReader interface {
	Usage(ctx context.Context, box Key) (Resources, error)
}

// URLPublisher refuses the reserved ports of its driver.
type URLPublisher interface {
	PublicURL(ctx context.Context, box Key, port int) (*url.URL, error)
	PublicURLTemplate(ctx context.Context, box Key, placeholder string) (string, error)
	BoxFromLabel(label string) (Key, error)
}

// DiskSnapshotTimeout bounds the wait for one disk snapshot.
const DiskSnapshotTimeout = 5 * time.Minute

// PodState is one pod of a site: its phase, its age and whether the scheduler has
// declined it.
type PodState struct {
	Name          string
	Labels        map[string]string
	Phase         string    // the pod phase: Pending, Running, Succeeded, Failed or Unknown
	Created       time.Time // when the pod was created
	Unschedulable bool      // the scheduler reports the pod as unschedulable
	Reason        string    // the reason of the PodScheduled condition when it is false; empty when none
	Message       string    // the message of that condition; empty when none
}

// A PodLister reads the pods that a label selector matches in one call.
type PodLister interface {
	Pods(ctx context.Context, selector string) ([]PodState, error)
}
