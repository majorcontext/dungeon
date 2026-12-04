# dungeon

dungeon runs untrusted code in sandboxes on Kubernetes.

- `sandbox` is the driver contract: `sandbox.Driver`, its value types, the
  optional capabilities (`Exec`, `PTY`, streaming `Start`, `Filer`, snapshots,
  pools, public URLs), and the conformance suite `sandbox/sandboxtest`.
- `sandbox/agentserver` is the in-sandbox agent; `sandbox/agentclient` and
  `sandbox/agentwire` are its client and wire types.
- `sandbox/fake` is an in-memory driver that passes the conformance suite.
- `kube` is the Kubernetes driver (gVisor `runsc` or plain pods). Egress goes
  through a per-sandbox Gatekeeper sidecar.

A caller passes its own naming, deployment and runtime settings
(`sandbox.Naming`, `sandbox.Deployment`, `sandbox.Runtime`), so the module
holds no tenant names.
