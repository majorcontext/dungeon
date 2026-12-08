---
name: dungeon-code-review
description: Dungeon-specific checks for a code review: the README contract, the driver conformance suite, the security boundary of the sandbox, the tofu modules, the charts, and the rules of a public repository. Use on every review of a dungeon pull request.
---

# Dungeon code review

Apply `.agents/skills/architecture-review/SKILL.md` for the review method. This file adds only what is specific to dungeon. The README decides; this file points.

## Where the contract is written

- `README.md` is the binding description of each package, chart, and module. Read the parts that the change touches. A change in behavior that the README does not describe in the same PR is a blocker.
- `sandbox` holds the driver contract, and `sandbox/sandboxtest` is its conformance suite. `sandbox/fake` and `kube` both run it.
- `.github/workflows/ci.yml` lists the gates.

## Questions for every change

A "yes" is a finding. Cite the README line and the code line.

1. Contract. Does a change of `sandbox.Driver`, a value type, or an optional capability leave the fake driver or the kube driver behind? Does the conformance suite pin the new behavior through the public driver, so both drivers run it?
2. Refusal before write. Does every refusal (a validation, a missing registration, an unsupported capability) happen before the driver writes anything to the cluster? A partial write on a refused call is a blocker.
3. Sandbox boundary. Does the change widen what code in a sandbox can reach: egress, the node, host networking, the metadata server, a token, a mount, a capability, a user id, a writable path that the agent trusts? Name the boundary and the test that pins it. An unpinned widening is a blocker.
4. Secrets. Does a secret, token, or key reach a log, an error string, an event, a label, an annotation, or a test fixture? Check `sandbox/redact` for the existing rule.
5. Tofu. For a change under `tofu/`:
   - Does an existing resource keep its address, or does a `moved` block map it? A rename without a `moved` block destroys and recreates live infrastructure.
   - Does an attribute of an existing resource change? Name any attribute that forces a replacement (for example a node pool disk size or machine type), and require the PR body to say so.
   - With default inputs, does the module create something it did not create before?
   - Does a `.tftest.hcl` run pin the new behavior?
6. Charts. For a change under `charts/`: do the default values render the same objects as before, unless the PR states the change? Does a DaemonSet or a Job keep its node selectors and tolerations in step with the pools that the tofu modules create?
7. Public repository. Does any file, test fixture, commit message, or PR text name a private host, project, bucket, person, or product of a caller? Use `example.com` and `example-project` in fixtures. A private name is a blocker.
8. Comments. New code carries no comment unless it states a constraint, a hazard, or a rejected alternative. A comment that restates the code, or that carries history, is a finding.

## How to report

- Lead with blockers, then other findings with their cost if left.
- Verify each finding in the code before you report it.
- Do not flag a pre-existing problem that the change does not touch or worsen.
- When there is nothing, say so and name the README parts you read.
