# dungeon

dungeon runs untrusted code in sandboxes on Kubernetes.

- `sandbox` is the driver contract: `sandbox.Driver`, its value types, the
  optional capabilities (`Exec`, `PTY`, streaming `Start`, `Filer`, snapshots,
  pools, public URLs), and the conformance suite `sandbox/sandboxtest`.
- `sandbox/agentserver` is the in-sandbox agent; `sandbox/agentclient` and
  `sandbox/agentwire` are its client and wire types.
- `sandbox.Sealer` writes a file that the box user can read but cannot
  change, for input that code in the sandbox must not alter. The agent
  serves it when `agentserver.Config.SealedDir` is set. It writes the file
  as the agent user, mode 0444, in that directory, and refuses the write
  when another user can change the directory. Run the agent as root with
  `ExecUID` set to the box user, and give a directory whose parents only
  root can change. The kube and fake drivers advertise `Caps.Sealer` only
  when `AgentSealed` is set. `sandboxtest.RunSealed` with
  `Subject.SealedByOtherUser` runs the cases that need a root agent; CI runs
  them with sudo.
- `sandbox.PodLister` (`Caps.Pods`) lists pods with their state in one call:
  `Pods(ctx, selector)` returns a `sandbox.PodState` for each pod of the
  driver's namespace that the label selector matches, with its name, labels,
  phase, creation time, and whether the scheduler reports it unschedulable
  (`Unschedulable`, `Reason`, `Message` of the false `PodScheduled`
  condition). An empty selector matches every pod of the namespace. The kube
  driver advertises it. The fake driver does not: it has no pods, so
  `Caps.Pods` is nil there.
- `sandbox/fake` is an in-memory driver that passes the conformance suite.
- `kube` is the Kubernetes driver (gVisor `runsc` or plain pods). Egress goes
  through a per-sandbox Gatekeeper sidecar. A task Job (`sandbox.TaskSpec`)
  runs on any runsc pool of a site. `TaskSpec.Class` runs it only where a
  sandbox of that size class runs: `small` or `large`, and `RunTask` returns an
  error for any other value, before it creates anything (the fake driver
  returns the same error). On a runsc site with a small-box pool the Job then
  selects only the pool of that class, so a small task is not scheduled on, and
  not preempted from, the pool of larger sandboxes. On a site without a small
  pool, and off the runsc profile, the placement does not change. An empty
  `Class` keeps every runsc pool. `Class` changes placement only, never the
  CPU, memory or storage that the task requests.
  Setting `cloud.google.com/compute-class` in `RunscNodeLabels` or
  `RunscSmallNodeLabels` selects the nodes of that GKE ComputeClass. Box Pods,
  warm placeholders, golden replicas, task Jobs and the pre-pull DaemonSets
  then tolerate the class taint. With no class label, nothing changes.
  GKE refuses a Pod that names two classes. When the pools of a site are of two
  classes, a task Job with an empty `Class` runs on the small pool only, and
  the pre-pull DaemonSets select the ready label of the runsc nodes instead.
  `RunscPrepullNodeLabels` lists more label sets whose nodes only the pre-pull
  DaemonSets also select and tolerate; box Pods do not use it, and an empty
  list changes nothing.
  `WorkspaceConfig.PreferredNodeTerms` lists preferred node-affinity terms
  (key, operator, values, weight) that a box Pod, golden replica or task Job
  mounting a workspace of the mount mode carries. They are soft: required
  affinity, node selector and tolerations do not change, so a term never
  keeps a Pod from scheduling. An empty list changes nothing.
  `TaskSpec.Extra` mounts one more virtual workspace of the same mode,
  read-only at an absolute path outside `/workspace` and `/repos`
  (`sandbox.MaxExtraWorkspaces`). The caller claims each workspace with the
  epoch of the task fence before `RunTask` and releases it after `DeleteTask`;
  a mount site refuses a workspace whose claim has another epoch. `DeleteTask`
  deletes the Job and returns; the pod, and so every mount, ends after it, and
  a claim that the caller releases earlier does not end a mount that is
  already published.
- Restricted companions. `Deployment.RestrictedCompanions` maps each
  restricted mode to the ConfigMap of its companion template, a config that
  the caller limits (for example, to the model APIs, or to an allowlist of
  hosts). A mode must be a label value and must not be a built-in template
  name (`cache-only`, `mldsa`, or empty), and each mode must name a
  ConfigMap. `Deployment.Validate` checks this. The client checks it on every
  restricted ensure, ready check and create, and fails with
  `ErrRestrictedUnavailable` while the registry is invalid. The error is
  `sandbox.ErrRestrictedUnavailable`; `cluster.ErrRestrictedUnavailable` is
  the same value. `EgressSpec.Template` fails with it for a `Restricted` mode
  that names a built-in template, in the kube driver and the fake alike.
- A sandbox created with `Spec.CompanionOnly` set to a restricted mode reaches
  only the pods of its own Gatekeeper companion that run that mode. Create
  fails with `ErrRestrictedUnavailable` for a mode that is not registered,
  before it writes anything to the cluster. Two site conditions are also checked:
  - The pod's egress NetworkPolicy blocks its own node and every
    host-network destination (the kubelet, the metadata server). NetworkPolicy
    support does not prove it, because a dataplane may exempt traffic to the
    pod's own node, so an operator verifies it live on the site and then sets
    `Client.NodeEgressPolicyEnforced`. The `gke-runsc-site` module carries the
    result as the variable `node_egress_policy_verified`, false by default,
    and outputs it. Without it, Create fails with
    `ErrCompanionOnlyUnenforced` and `EnsureEgress` with
    `ErrRestrictedUnavailable`, never with a weaker box.
  - No other NetworkPolicy in the namespace selects the pod and allows
    egress. Policies add up, so such a policy would widen the box. Create
    lists the policies and fails with `ErrCompanionOnlyUnenforced` when one
    selects the new pod, or the labels of an existing pod it would reuse. A
    site keeps this true when every permissive egress policy selects an
    opt-in label that a companion-only pod never carries, and no egress
    policy has an empty pod selector.

  Its own NetworkPolicy then has one egress rule, on the Gatekeeper port, to
  the pods of that companion whose mode label is the `CompanionOnly` mode.
  A companion of another mode, restricted or not, does not match. It has no
  public internet, no DNS, and none of `ExtraEgress` or the plain egress
  CIDRs. The mode holds for one Create, so pass it on every Create of the
  box. Create with `Adopt` reports a miss for it, because a pooled replica
  runs under the pool's wider policy.
- A sandbox created with `Spec.Disposable` holds nothing that outlives it. The
  pod that Create starts gets 1 second to stop, not 30. An adopted replica
  keeps the grace it started with.
- A sandbox created with `Spec.NoPublicEgress` has no egress rule to public
  addresses. It keeps its normal companion, `Deployment.ExtraEgress` and the
  plain egress CIDRs. A pod that Create starts gets the site nameserver only.
  The sandbox may adopt a pooled replica: the claimed pod takes the policy of
  its sandbox, and keeps the nameservers it started with. The policy refuses
  the public ones, and `Driver.PoolNoPublicEgress` leaves both the rule and the
  public nameservers out of the golden-pool replicas. Both settings need
  `Driver.DNSNameserver`; without it, Create fails before it writes or adopts
  anything. The setting holds for one Create, so pass it on every Create of the
  sandbox. It is no full isolation, unlike `CompanionOnly`: Create does not
  check for another policy that allows egress, or that the dataplane applies
  egress policy to the node. A dataplane may drop a refused packet with no
  answer, so a direct connection can end only at the timeout of its caller.
- `EgressSpec.Restricted` names a restricted mode and builds the companion
  from the ConfigMap of that mode. Its pods carry the mode name as their mode
  label. It wins over `CacheOnly` and `MLDSA` and never falls back to another
  template: without that ConfigMap, for an unregistered mode, for a built-in
  template name, or on a client that runs no companions, `EnsureEgress` fails.
  An ensure never reuses or rolls a companion of another mode, in either
  direction and between two restricted modes. It deletes that companion
  first and creates the new one only once the old one and its pods are gone,
  so the two never serve the box together. If a companion of another mode
  appears before the create, the delete and create run again, and after
  three attempts `EnsureEgress` fails. `EgressReady` takes the `EgressSpec`
  and reports ready only for a companion of that mode whose rollout is
  complete, with no pod terminating. Where the cluster does not count
  terminating replicas, it lists the companion pods, so the `sandbox-rbac`
  module grants `list` on pods in the companion namespace. A restricted
  `EgressReady` fails with `ErrRestrictedUnavailable` where `EnsureEgress`
  would.

- Companion ingress rules. With `Client.CompanionIngressRules`, `EnsureEgress`
  writes a NetworkPolicy, owned by the companion Deployment, that admits the
  pods with the box label of that companion on its ports. A pod that is claimed
  from a golden pool gains the box label while it runs, and a dataplane can take
  tens of seconds to apply a rule to it. Each replica pod therefore carries a
  random `egress-client` label from creation. After a claim, call
  `Driver.AdmitEgressClient` with `Created.EgressClient`; the companion then
  admits that one pod, and an empty label is an error. The next call replaces
  that rule. `EnsureEgress` with a claim writes the rule again for the live
  adopted pod of the box, and clears it only when the box has no such pod. When
  it cannot read the pods it fails and keeps the rule. The rule carries the
  fence of its writer, so a late call of an older claim fails with `ErrFenced`.
  `PoolEgress.Open` gets the label of a parked replica in
  `JJPool.EgressClient`. `Driver.AdmitBox` writes the box rule for a companion
  that started before. A pod that a policy selects refuses every other peer, so
  a site that turns the rules on in steps first installs a policy that admits
  all ingress to the companions, and later replaces it with one that denies it.

A caller passes its own naming, deployment and runtime settings
(`sandbox.Naming`, `sandbox.Deployment`, `sandbox.Runtime`), so the module
holds no tenant names.

## Platform

The cluster, access and node setup that the `kube` driver assumes also live
here. Pin each piece to one dungeon tag.

- `tofu/sandbox-rbac` is an OpenTofu module. It creates the sandbox
  namespaces, the Roles and bindings for the driver, the Gatekeeper and
  workload egress policy, and the RBAC that the runsc installer needs.
  Key inputs: `name_prefix`, the sandbox namespace, and the driver identity
  (`driver_ksa` or `driver_gcp_user`).
- `tofu/gke-runsc-site` is an OpenTofu module for one GKE site: the cluster,
  network, node service account and the runsc node pools. `additional_box_pools`
  adds pools of other machine shapes, each optionally limited to some of the site zones. `disk_iops` and `disk_throughput_mibps`
  provision the boot disk of a pool. Set both or neither, and only on a new pool: a change on an existing pool can replace its nodes.
  `compute_classes` outputs ComputeClass
  manifests that order those pools as fallbacks. Both default to empty.
- `cmd/runsc-installer` is the node agent. It installs `runsc` on a node,
  checks it with a smoke sandbox, and publishes readiness through node
  labels. It reads `NODE_NAME`, `LABEL_DOMAIN` and `INSTALL_NAME`. On a
  node with the `runsc-preloaded` label, it records the cache label and the
  host boot ID in node annotations. A new boot clears readiness and
  restores the startup taint until the runtime passes its checks again.
  The agent first installs runsc under the containerd handler
  `<INSTALL_NAME>-verify`, which no RuntimeClass names, and runs the smoke
  sandbox through it. It adds the `runsc` handler only after the smoke
  passes on the current boot (a marker under `/run`). It removes the handler
  again when the version check or the smoke fails, or before it writes new
  binaries or a new `runsc.toml`, so a Pod already bound to the node cannot
  start on an unverified runtime. A failed periodic health check clears
  readiness and restores the startup taint but keeps the handler: the
  verified files have not changed, and removing the handler restarts
  containerd. A
  changed or missing cache label, an unreadable boot ID or a malformed
  record quarantines the node: `NoSchedule` and `NoExecute` taints and a
  cordon. When `CACHE_IDENTITY_FILE` names a host file (a glob that must
  match one file) on the cache disk, the agent also records its SHA-256 and
  quarantines the node when the file changes or cannot be read.
- `charts/runsc-installer` is the Helm chart that runs the agent as a
  DaemonSet and creates the `runsc` RuntimeClass. Required values:
  `labelDomain` (the label and taint domain, such as `example.com`),
  `installName` (a lowercase name such as `runsc`; it names the host
  directory `/var/lib/google/<installName>` and the other host files on each
  node),
  `image.repository`, `image.digest`, and `nodeSelector` or
  `nodeSelectorExpressions` that select the runsc node pool. Set
  `tolerations` and `runtimeClassTolerations` for your pool taints, and
  `cacheIdentityFile` to set `CACHE_IDENTITY_FILE`. The pod is ready only
  when `<installerPath> ready` passes: this installer build (a hash of its
  executable and the runsc release) verified the runtime on this boot, the
  `runsc` handler is in the drop-in, and no containerd restart is pending.
  A new installer image therefore verifies again before its pod is ready.
  A quarantined node also reports ready once this installer container has
  seen the quarantine (the record lives in the container filesystem, so a
  new container starts without it) and while it stays quarantined, since
  it runs no Pods and only waits for removal, so it does not hold a
  rollout. `installerPath` defaults to
  `/usr/local/bin/<installName>-installer`. The DaemonSet rolls one node at
  a time and waits `minReadySeconds` (default 10) after each ready pod, so a
  rollout verifies one node before it moves to the next.
  To change the runsc release without a drain, pass a new `installName` that
  holds the release, such as `runsc-20261214-0`, and set `installerPath`,
  because its default follows `installName`. The new files then go to a new
  host directory, and running sandboxes keep the old one. The agent never
  deletes an old directory. Delete one only when no sandbox on the node uses
  it and you no longer need to roll back to it. Under the same `installName`,
  a new release replaces the files of running sandboxes, so drain the pool
  first. The pinned release needs containerd 2.0 or later: its shim reports
  protocol version 3, which containerd 1.7 refuses.
- `cmd/scratch-csi` is a CSI node plugin for inline ephemeral volumes of a
  fixed size. For each volume it makes a sparse file in its state directory,
  formats it as ext4, attaches it to a loop device that clears itself, and
  mounts it at the target. `df` in the pod shows the size, and a write past
  it fails with `ENOSPC`. The kubelet does not count the volume toward the
  ephemeral storage of the pod, so the pod is not evicted for its own use of
  the volume; node-pressure eviction still applies when the node disk fills.
  The sum of all image sizes on a node stays within `--budget-mib`, and a
  publish past it fails with `ResourceExhausted`. A pod gives only the
  attribute `sizeMiB`, an integer from 64 to `--max-size-mib`, and only a
  pod of an allowed namespace gets a volume. Publish and unpublish act only
  on a mount of their own image, which they find by the device and inode of
  the loop device, and a volume still mounted elsewhere is not detached. A
  pod that the kubelet publishes again on the same node keeps its image. At
  start, the plugin checks that the kubelet pod directory lists its own pod
  (`POD_UID`), then deletes the image files of each pod that the directory
  no longer lists; it logs and leaves any other file. It needs `mkfs.ext4`
  in its image.
- `charts/scratch-csi` runs the plugin as a privileged DaemonSet with no
  service account token and a deny-all `NetworkPolicy`, and creates its
  `CSIDriver`. The plugin serves only a unix socket and makes no network
  calls. The `NetworkPolicy` blocks pod traffic only where the CNI enforces
  it, and a CNI can still allow traffic from the node itself. Required
  values: `driverName`, `allowedNamespaces`, `image.repository`,
  `image.digest`, `nodeGroupLabel`, and `nodeGroups`. Each node group has a
  `name`, the `values` of `nodeGroupLabel` that select its nodes, and a
  `budgetMiB` of at least `maxSizeMiB`, and gets its own DaemonSet. The chart
  refuses two groups that list the same value, so a node never runs two
  plugins. `nodeSelector` and `nodeSelectorExpressions` add constraints to
  every group. `stateDir` must be directly under `/var/lib`.
  Give each pod that uses a volume an ephemeral-storage request of at least
  its size, so the scheduler reserves the disk.
- `kube.Driver.DisklessDataCSIDriver` names that driver. When it is set, the
  `/data` of a diskless sandbox and of a jj pool replica is a scratch volume
  of `kube.DisklessDataLimitMiB` in place of an `emptyDir` with that size
  limit. The ephemeral-storage request of the pod does not change, so the
  scheduler still reserves the space on the node.

Use a module at a tag:

```hcl
module "sandbox_rbac" {
  source = "git::https://github.com/majorcontext/dungeon.git//tofu/sandbox-rbac?ref=<tag>"
}
```

Build the installer image from `./cmd/runsc-installer`, and the scratch
plugin image from `./cmd/scratch-csi` with `mkfs.ext4`, at the same tag. Use
the chart from a checkout of that tag:
`helm upgrade --install runsc-installer charts/runsc-installer`.

## License

MIT. The files in `kube/cluster/testdata/crds` are Apache-2.0, because they come from the Kubernetes agent-sandbox project.
