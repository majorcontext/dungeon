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
  network, node service account and the runsc node pools.
- `cmd/runsc-installer` is the node agent. It installs `runsc` on a node,
  checks it with a smoke sandbox, and publishes readiness through node
  labels. It reads `NODE_NAME`, `LABEL_DOMAIN` and `INSTALL_NAME`.
- `charts/runsc-installer` is the Helm chart that runs the agent as a
  DaemonSet and creates the `runsc` RuntimeClass. Required values:
  `labelDomain` (the label and taint domain, such as `example.com`),
  `installName` (a lowercase name such as `runsc`; it names the host
  directory `/var/lib/google/<installName>` and the other host files on each
  node, so a consumer that already installed runsc under some name must keep
  passing that name),
  `image.repository`, `image.digest`, and `nodeSelector` or
  `nodeSelectorExpressions` that select the runsc node pool. Set
  `tolerations` and `runtimeClassTolerations` for your pool taints.

Use a module at a tag:

```hcl
module "sandbox_rbac" {
  source = "git::https://github.com/majorcontext/dungeon.git//tofu/sandbox-rbac?ref=<tag>"
}
```

Build the installer image from `./cmd/runsc-installer` at the same tag. Use
the chart from a checkout of that tag:
`helm upgrade --install runsc-installer charts/runsc-installer`.
