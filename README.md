# ax-overseer

Prototype backend integrating Overseer, Factory, and repo-agent from `gke-labs/gemini-for-kubernetes-development` with Agent Executor (AX) and Agent Substrate.

## Summary

This repository reconciles standard `agents.x-k8s.io/v1alpha1` Sandbox custom resources onto AX Tasks instead of Kubernetes Pods and PVCs. Unmodified Overseer loops, Factory recipes, and repo-agent dashboards keep working through a thin transport bridge over Agent Substrate's ingress router while gaining Substrate actor multiplexing, sub-second suspend/resume, and pre-warmed AX Workspace snapshots.

## Layout

- [cmd/ax-sandbox-controller/main.go](cmd/ax-sandbox-controller/main.go) watches Sandbox resources and reconciles create, suspend, resume, workspace binding, capacity backoff, and finalizer deletion against the AX control plane.
- [pkg/controller/reconciler.go](pkg/controller/reconciler.go) translates Sandbox specs into AX Tasks and stamps actor routing state onto Sandbox annotations and status.
- [pkg/substrate/template.go](pkg/substrate/template.go) provisions a content-addressed Substrate ActorTemplate so AX runs the custom runner entrypoint without overwriting it with the default runner volume.
- [cmd/ax-factory-runner/main.go](cmd/ax-factory-runner/main.go) embeds the AX runner on port 80 and reverse-proxies Factory daemon HTTP, chunked log streams, and WebSocket terminal upgrades to loopback port 49990.
- [Dockerfile.factory-ax](Dockerfile.factory-ax) builds the combined runner, Factory, Node.js 22, and `@google/gemini-cli` image with `/workspaces` symlinked to `/workspace` for AX Workspace snapshot compatibility.
- [deploy/sandbox-crd.yaml](deploy/sandbox-crd.yaml) installs the `agents.x-k8s.io/v1alpha1` Sandbox CRD.
- [test/e2e/e2e_test.go](test/e2e/e2e_test.go) runs 6 live lifecycle, streaming, WebSocket PTY, suspend/resume, and pre-warmed Workspace scenarios against a local AX cluster.
- [test/e2e/live_gemini_test.go](test/e2e/live_gemini_test.go) runs a live AX Gateway (configured via `AX_OVERSEER_E2E_GATEWAY`, for example `gemini-gw`) + Gemini CLI + Factory `ask:` + `acpd` session scenario verifying placeholder-only secret isolation, default-deny egress, GitHub cloning, and gateway header injection.

## Dependencies

This prototype builds against two companion integration branches (resolved automatically by `go.mod` and `test/e2e/go.mod`):

- [Jefftree/ax@feat/overseer-integration](https://github.com/Jefftree/ax/tree/feat/overseer-integration) ([compare](https://github.com/google/ax/compare/main...Jefftree:ax:feat/overseer-integration))
- [Jefftree/gemini-for-kubernetes-development@feat/ax-integration](https://github.com/Jefftree/gemini-for-kubernetes-development/tree/feat/ax-integration) ([compare](https://github.com/gke-labs/gemini-for-kubernetes-development/compare/main...Jefftree:gemini-for-kubernetes-development:feat/ax-integration))

## Quickstart

Unit tests (standalone, no sibling checkouts required):

```bash
make test
```

Full live end-to-end suite against a running `ax-local` cluster (set `FACTORY_DIR` if your `gemini-for-kubernetes-development` checkout is not at `../gemini-for-kubernetes-development/factory`, and set `AX_OVERSEER_E2E_GATEWAY` to include the live Gemini Gateway test):

```bash
AX_OVERSEER_E2E_GATEWAY=gemini-gw make test-e2e
```

## Gaps Found

- Custom runner images cannot use `spec.profile.image` directly because `ax-server` unconditionally mounts its default runner volume and overwrites the container entrypoint. The controller works around this with a managed Substrate ActorTemplate.
- Direct router traffic to a suspended sandbox auto-resumes the Substrate container in ~250ms, but returns HTTP 502 because rootfs snapshots restart the runner waiting for `ax-server` to push the task assignment again. Callers must resume through `spec.replicas: 1` (calling AX `ResumeTask`).
- The Substrate ingress router restricts client certificates to the `ax-server` SPIFFE identity by default, so external controllers need either a matching short-lived certificate or an expanded router allowlist.
