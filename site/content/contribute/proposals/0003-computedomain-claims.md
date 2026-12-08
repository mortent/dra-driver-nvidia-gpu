---
title: 0003 — ComputeDomain claims
linkTitle: ComputeDomain claims
weight: 4
description: Replace per-workload ComputeDomain CRs with cluster-scoped per-clique DRA ResourceSlices and shared ResourceClaims on top of static IMEX daemons.
---

| Field          | Value                                                                                                                      |
|----------------|----------------------------------------------------------------------------------------------------------------------------|
| Status         | provisional                                                                                                                |
| Authors        | @mortent                                                                                                                   |
| Created        | 2026-12-08                                                                                                                 |
| Depends on     | [0001 channel reservations](0001-computedomain-channel-reservations.md), [0002 static IMEX daemons](0002-static-imex-daemons.md) |
| Related issues | TBD                                                                                                                        |

## Summary

Add a cluster-wide `claim` mode (`resources.computeDomains.mode: claim`, unlocked by the Alpha `ComputeDomainClaims` feature gate) that replaces per-workload `ComputeDomain` CRs with cluster-scoped, per-clique `ResourceSlice`s and shared `ResourceClaim`s built on static IMEX daemons (`ComputeDomainDaemonSet`).
Workloads request `DeviceClass compute-domain.nvidia.com` through a PodGroup-owned or manually shared `ResourceClaim` with zero opaque device configuration.
The Kubernetes scheduler allocates one clique's `domain` device and stamps `ResourceClaim.status.allocation.nodeSelector` so all pods in the group, including replacement pods, stay fenced to that NVLink clique.
The controller assigns one unique IMEX channel per claim in `[1, imex.maxChannels)` in a single `ResourceClaim.status.devices` write, and the kubelet plugin injects that channel using the node's static IMEX daemon without creating per-workload CRs, DaemonSets, or generated claim templates.

## Motivation

### Who is asking for this, and why?

Distributed AI training and inference orchestration on Multi-Node NVLink (MNNVL) clusters (GB200/GB300 NVL72 and multi-rack NVL576) is converging on native Kubernetes `Workload` and `PodGroup` APIs through controllers such as JobSet and LeaderWorkerSet (LWS).
With static IMEX daemons (`0002`) and channel reservations (`0001`), IMEX daemons already follow the fabric rather than individual workloads, yet every workload still needs a `ComputeDomain` CR that creates a per-workload `ResourceClaimTemplate`.
That indirection forces every workload controller to integrate an NVIDIA-specific CRD and prevents `kube-scheduler` from fencing a gang of pods (and future replacement pods) to one NVLink clique through a single shared `ResourceClaim`.
Representing each NVLink clique as a cluster-scoped `ResourceSlice` lets orchestrators use standard `DRAWorkloadResourceClaims` (KEP-5729) and `TopologyAwareWorkloadScheduling` while packing concurrent 1/2/4-GPU sub-node PodGroups onto shared nodes with isolated IMEX channels.

### Goals

- Eliminate per-workload `ComputeDomain` CRs and generated `ResourceClaimTemplate`s when `resources.computeDomains.mode: claim` is configured.
- Fence all pods sharing a `ResourceClaim` (including replacement pods after node failure) to one NVLink clique through `ResourceClaim.status.allocation.nodeSelector`.
- Assign one unique IMEX channel in `[1, imex.maxChannels)` per `(clique, claim)` with a single `ResourceClaim.status.devices` write and no custom `ResourceClaim` finalizer.
- Accept both `PodGroup`-owned claims and manually shared `ResourceClaim`s without coupling the driver to `scheduling.k8s.io` API versions.
- Support concurrent sub-node PodGroups (1/2/4-GPU) on the same node with distinct IMEX channels on top of `ComputeDomainDaemonSet`.
- Keep `mode: crd` behavior, RBAC, CRDs, webhook, `compute-domain-daemon`, `templates/`, and `make generate` outputs unchanged.

### Non-goals

- Supporting `imex.daemonLifecycle: perComputeDomain` or `hostManaged` under `mode: claim`; `mode: claim` runs on `imex.daemonLifecycle: static` only.
- Running `mode: crd` and `mode: claim` side by side in the same cluster, or live in-place migration of active `ComputeDomain` CR workloads.
- Making the `ResourceSlice` grouping label configurable (`--domain-topology-key`); slices stay fixed 1:1 to `nvidia.com/gpu.clique`.
- Mirroring static IMEX daemon health (`readyNodes`/`expectedNodes`) into `ResourceClaim.status.devices`.
- Rejecting `ResourceClaim`s whose `status.reservedFor` does not reference a `PodGroup`.

## Why this belongs in the NVIDIA DRA driver

Upstream Kubernetes DRA core supplies cluster-scoped `ResourceSlice`s with `nodeSelector`, multi-allocatable devices (`DRAConsumableCapacity`), claim device status (`DRAResourceClaimDeviceStatus`), and `PodGroup` claim sharing (`DRAWorkloadResourceClaims`; Kubernetes `v1.37.0+` ships PR #140269 / commit `7825e69ccea`).
Kubernetes intentionally has no knowledge of NVLink cliques, IMEX channels, or `ComputeDomainDaemonSet` readiness, so clique slice publication and per-clique channel assignment belong in this driver.
Legacy device plugins cannot express cluster-scoped clique slices, share one claim across pods on different nodes, or inject per-claim IMEX channels via CDI.
GPU Operator handles host driver installation and cluster enablement rather than DRA claim admission or per-claim CDI injection.
Building an external controller would duplicate clique discovery, `channelAssigner` bookkeeping, and `ComputeDomainDaemonSet` deletion/update protection outside the driver that already owns `compute-domain.nvidia.com`.

## Proposal

### User-facing example

The YAML excerpts below show the full surface an administrator and workload author touch in `mode: claim`.

Helm values enable the mode on top of static IMEX daemons (excerpt):

```yaml
resources:
  computeDomains:
    mode: claim
    imex:
      daemonLifecycle: static
featureGates:
  ComputeDomainClaims: true
  ComputeDomainDaemonSet: true
  ComputeDomainChannelReservations: true
```

The cluster administrator creates the singleton `ComputeDomainDaemonSet` once before workloads run.
Set `spec.maxNodesPerClique` at creation time because it defaults to `18` and is immutable; multi-rack NVL576 cliques require sizing it to at least `72` or `144` depending on node count per clique:

```yaml
apiVersion: resource.nvidia.com/v1beta1
kind: ComputeDomainDaemonSet
metadata:
  name: default
spec:
  maxNodesPerClique: 72
  updateStrategy:
    type: RollingUpdate
```

Workloads share one reusable `ResourceClaimTemplate` per namespace with zero opaque device configuration:

```yaml
apiVersion: resource.k8s.io/v1
kind: ResourceClaimTemplate
metadata:
  name: compute-domain
spec:
  spec:
    devices:
      requests:
      - name: domain
        exactly:
          deviceClassName: compute-domain.nvidia.com
```

A `scheduling.k8s.io/v1beta1` `Workload` and `PodGroup` reference that template through `DRAWorkloadResourceClaims`.
On multi-rack NVL576, `schedulingConstraints.topology` can still pack pods onto one rack inside the allocated NVLink clique (partial workload and pod excerpt):

```yaml
apiVersion: scheduling.k8s.io/v1beta1
kind: Workload
metadata:
  name: train-job
spec:
  podGroupTemplates:
  - name: workers
    schedulingPolicy:
      gang:
        minCount: 4
    schedulingConstraints:
      topology:
      - key: topology.kubernetes.io/rack
    resourceClaims:
    - name: nvlink-domain
      resourceClaimTemplateName: compute-domain
---
apiVersion: scheduling.k8s.io/v1beta1
kind: PodGroup
metadata:
  name: train-job-workers-0
spec:
  workloadRef:
    workloadName: train-job
    templateName: workers
  schedulingPolicy:
    gang:
      minCount: 4
  schedulingConstraints:
    topology:
    - key: topology.kubernetes.io/rack
  resourceClaims:
  - name: nvlink-domain
    resourceClaimTemplateName: compute-domain
---
# Matching Pod spec excerpt inside PodGroup train-job-workers-0:
spec:
  schedulingGroup:
    podGroupName: train-job-workers-0
  resourceClaims:
  - name: nvlink-domain
    resourceClaimTemplateName: compute-domain
  containers:
  - name: worker
    resources:
      claims:
      - name: nvlink-domain
```

When `kube-scheduler` allocates the `PodGroup`'s `ResourceClaim` from a clique's `ResourceSlice`, the controller writes one ~75-byte device status entry:

```yaml
status:
  devices:
  - driver: compute-domain.nvidia.com
    pool: nvlink-domain-9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766
    device: domain
    shareID: 7e9b5c30-9f5c-4c36-9f91-5c5c75d4d211
    conditions:
    - type: compute-domain.nvidia.com/ChannelAdmitted
      status: "True"
      reason: Admitted
    data:
      channel: 1
      imexDomain: 9561f0f1-93a2-4d52-9e29-4041d4aa1d4c.32766
```

### Affected components

- [ ] `api/` (no CRD, opaque config, or `make generate` changes; `DeviceClass compute-domain.nvidia.com` carries zero opaque device configuration)
- [ ] `gpu-kubelet-plugin`
- [x] `compute-domain-kubelet-plugin` (top-level mode dispatch, one-shot `daemon-0` publication, new `domain_claim.go`, and Prepare/CDI/checkpoint hardening)
- [x] `compute-domain-controller` (top-level mode dispatch, new `domain_slice.go` and `domain_claim.go`, startup API discovery and leftover warnings, `activeNodes()` callback into `ComputeDomainDaemonSetManager`)
- [ ] `compute-domain-daemon` (unchanged; reuses static IMEX daemon mode from `0002`)
- [ ] admission webhook (`cmd/webhook/` unchanged; no opaque config added)
- [x] Helm chart (`deployments/helm/dra-driver-nvidia-gpu/`: `resources.computeDomains.mode`, `deviceclass-compute-domain.yaml`, conditional controller `resourceslices` write RBAC, template validation)
- [x] CDI spec generation (`cdi.go` `GetClaimDevice` takes `result.Device` `"domain"`)
- [ ] Metrics (no new Prometheus metrics in Alpha)
- [ ] Kubelet-plugin checkpoint schema (no schema bump; populates `CheckpointedDevice.ShareID` which already has `omitempty` in `checkpointv.go`)
- [x] Documentation (`site/content/docs/reference/feature-gates.md` and ComputeDomain guides)
- [x] CI / testing (unit tests, Kind/envtest, and `TEST_CD_MODE=claim-static` in BATS)

Runtime Go templates under `templates/` are unchanged.

### Authoritative state owner

Every runtime state surface has one writer and explicit readers:

| State | Authoritative writer | Readers | Persistence & rebuild |
|---|---|---|---|
| `nvidia.com/gpu.clique` node label | `compute-domain-kubelet-plugin` (retained across restarts in `static` mode) | `DomainSliceManager`, `ComputeDomainDaemonSetManager`, `kube-scheduler` | Node metadata; refreshed periodically from NVML |
| Cluster `ResourceSlice` (`nvlink-domain-<sanitized>`) | `DomainSliceManager` in `compute-domain-controller` (leader-elected) | `kube-scheduler` | Pre-seeded from synced Node informer before `StartController` |
| `ResourceClaim.status.devices[]` (`ChannelAdmitted`/`ChannelRejected`, `{channel, imexDomain}`) | `DomainClaimManager` in `compute-domain-controller` (leader-elected, 1 write per claim) | `compute-domain-kubelet-plugin` | In-memory `channelAssigner` rebuilt from admitted claims on startup |
| Static IMEX daemon health & clique membership | `ComputeDomainDaemonSetManager` (`ComputeDomainDaemonSet.status`) and `compute-domain-daemon` (`ComputeDomainClique`) | Cluster admins and `compute-domain-kubelet-plugin` | Unchanged from `0002` |
| Node-local prepared claims & CDI specs | `compute-domain-kubelet-plugin` (`CheckpointV2` and transient CDI files) | `kubelet` and container runtime | Validated against `NodeBootID` and API server on startup |

### Smallest valuable slice

Implementation splits into four buildable, independently testable vertical PRs:

1. **Feature gate, mode config, and validation:** Register `ComputeDomainClaims` (Alpha, `0.6`) in `pkg/featuregates/`, add `ComputeDomainMode` (`crd` | `claim`) and strict `Channel *int` decoding in `pkg/imex/`, wire `--compute-domain-mode` in controller and kubelet-plugin `main.go`, and add fail-fast checks in Helm `_helpers.tpl` and `validation.yaml`.
2. **Controller `DomainSliceManager`:** Add `cmd/compute-domain-controller/domain_slice.go` with synced Node informer pre-seeding, DNS-safe pool names (`nvlink-domain-<sanitized>`), `nvidia.com/gpu.clique` `nodeSelector` and `cliqueID` attribute, and unit tests including a `SyncDelay=1ms` restart test.
3. **Controller `DomainClaimManager` and top-level dispatch:** Add `cmd/compute-domain-controller/domain_claim.go` (`channelAssigner` reuse, startup `Restore()`, single-write status updates, `activeNodes()` callback into unchanged `ComputeDomainDaemonSetManager`), wire `servesResource` discovery, mode dispatch, and startup leftover warnings in `controller.go`, and add unit tests.
4. **Kubelet plugin, Helm chart, and docs:** Add `cmd/compute-domain-kubelet-plugin/domain_claim.go`, apply the targeted hardening fixes in `driver.go`, `computedomain.go`, `cdi.go`, `device_state.go`, `prepared.go`, and `types.go`, add `deviceclass-compute-domain.yaml` and conditional `resourceslices` write verbs in `rbac-controller.yaml`, and update `site/content/docs/reference/feature-gates.md`.

## Design

### API changes

The table below distinguishes user-facing contracts from internal implementation details:

| Surface | Stability / Scope | Contract |
|---|---|---|
| Feature gate `ComputeDomainClaims` | **User-facing** (Alpha, `Default: false`, `0.6`) | Unlocks `resources.computeDomains.mode: claim` and `--compute-domain-mode=claim`. |
| Helm value `resources.computeDomains.mode` / flag `--compute-domain-mode` | **User-facing** | `"crd"` (default) or `"claim"`. Mutually exclusive cluster-wide mode. |
| `DeviceClass compute-domain.nvidia.com` | **User-facing** | Selects `device.driver == 'compute-domain.nvidia.com' && device.attributes['compute-domain.nvidia.com'].type == 'domain'`. Zero opaque device config. Rendered only in `mode: claim`; legacy `compute-domain-channel.nvidia.com` and `compute-domain-default-channel.nvidia.com` are omitted in `mode: claim`. |
| `ResourceClaim.status.devices[]` | **User-facing** | Event-driven channel admission only: `ChannelAdmitted` or `ChannelRejected` condition plus `{channel, imexDomain}` (~75 B, 1 write per claim). |
| Cluster `ResourceSlice` schema | **Implementation detail** | Pool `nvlink-domain-<sanitized>`, `spec.nodeName: ""`, `spec.nodeSelector` matching `nvidia.com/gpu.clique`, one capacity-less device `domain` with `allowMultipleAllocations: true`, attributes `type: "domain"` and `cliqueID: <raw-clique>`, no `BindingConditions`, and no `nodeCount`. |
| Controller `ClusterRole` RBAC | **Implementation detail** | Expands `resourceslices` verbs to `["get", "list", "watch", "create", "update", "patch", "delete"]` only when `mode: claim`. Retains `resourceclaims/driver` (`resourceNames: ["compute-domain.nvidia.com"]`) and `resourceclaims/status` (`update`). Leaves `mode: crd` RBAC untouched. |

No CRDs, `api/` types, webhook handlers, `compute-domain-daemon` code, or runtime `templates/` change.

### Mode dispatch and startup validation

Both `compute-domain-controller` and `compute-domain-kubelet-plugin` dispatch at the top level (`controller.go` and `driver.go`) between `mode: crd` and `mode: claim`, keeping legacy managers untouched.
In `mode: claim`, both Helm templates and binary startup fail fast unless `imex.daemonLifecycle: static` is set and reject `perComputeDomain`, `hostManaged`, deprecated `imex.mode` or `imex.isolation`, `NodeLocalFabricIPC`, and `ADDITIONAL_NAMESPACES` / `--additional-namespaces`.
At controller startup in `mode: claim`, the controller runs `servesResource` for `resource.k8s.io/v1` `resourceslices` alongside `claimAdmissionSupported()` for `resourceclaims` and exits non-zero if either resource is unavailable.
To guard accidental mode switches without changing `mode: crd` RBAC, startup logs a warning if leftover `ComputeDomain` CRs exist in `mode: claim`, or if leftover `nvlink-domain-*` `ResourceSlice`s exist in `mode: crd`.

### Clique slice publication (`DomainSliceManager`)

In `mode: claim`, each kubelet plugin auto-enables and retains `nvidia.com/gpu.clique` across restarts (existing `StaticDaemon()` behavior in `computedomain.go`) and publishes only `daemon-0` in a one-shot slice publish, bypassing `channel_publisher.go`, `channel-0`, and the per-node `channel` device.
`DomainSliceManager` watches Nodes on `nvidia.com/gpu.clique`, waits for the Node informer cache to sync, and pre-seeds `resourceslice.Options.Resources` before calling `resourceslice.StartController` so a controller restart never triggers an empty-pool wipe window.
Each clique becomes one cluster-scoped `ResourceSlice` whose pool name is `nvlink-domain-<sanitized>` (lowercase DNS-subdomain safe, appending a short deterministic hash when sanitization alters the raw clique string), while `attributes.cliqueID` and `spec.nodeSelector` preserve the raw label value.
`BindingConditions` are omitted because static IMEX daemons are shared across workloads, so pods bind immediately while `Prepare` waits for the channel, matching existing shared-daemon behavior in `driver.go`.
`nodeCount` is omitted so node churn inside an existing clique does not bump slice generations.

### Channel assignment and daemon protection (`DomainClaimManager`)

`DomainClaimManager` processes any allocated `ResourceClaim` targeting `compute-domain.nvidia.com`, whether owned by a `PodGroup` or shared manually, treating one `ResourceClaim` as one IMEX channel in one clique with zero `scheduling.k8s.io` API coupling.
On startup, it restores existing assignments from cached claims that carry `ChannelAdmittedCondition == True` into the existing `channelAssigner` before admitting new claims.
For each newly allocated claim, it extracts `<clique>` from `status.allocation.nodeSelector`, assigns a unique channel in `[1, imex.maxChannels)` keyed by `(imexDomain, claim.UID, shareID/request)`, and writes `ChannelAdmitted=True` + `{channel, imexDomain}` (or `ChannelRejected=True` if channels are exhausted) in a single status update.
No custom `ResourceClaim` finalizer is added; when a claim is deallocated or deleted, `DomainClaimManager` calls `channelAssigner.Forget(claim.UID)`.

To protect static IMEX daemons without modifying `ComputeDomainDaemonSetManager`, `DomainClaimManager` supplies an `activeNodes()` callback that expands each allocated domain claim's `status.allocation.nodeSelector` over cached Nodes by reusing `nodeSelectorOperators` (`computedomaindaemonset.go`).
If a claim has a `nil` selector or an unsupported operator, `activeNodes()` fails closed to all cached clique nodes.
If an allocated claim matches zero cached nodes, `activeNodes()` includes a non-node sentinel key so `ComputeDomainDaemonSetManager.delete()` keeps `DeletionBlocked` active while `nodesLosingDaemons()` ignores the sentinel (it matches only real pod node names).

### Node Prepare, Unprepare, and hardening fixes

In `mode: claim`, `driver.go` routes workload domain claims to `cmd/compute-domain-kubelet-plugin/domain_claim.go` while keeping existing `StaticDaemon()` daemon `Prepare` (`COMPUTE_DOMAIN_DAEMONSET_UID`) unchanged.
Because `applyComputeDomainChannelConfigSharedDomain` (`device_state.go`) injects a single assigned channel and ignores `allocationMode: All`, no opaque device configuration is needed.
The kubelet-plugin path addresses six verified behaviors on `main`:

- **CDI device name (`cdi.go`):** Pass `result.Device` (`"domain"`) into `GetClaimDevice` so returned CDI device IDs match `<uid>-domain` generated by `CreateClaimSpecFile`.
- **Strict channel decoding (`pkg/imex/channels.go`, `domain_claim.go`):** Decode into an explicit `Channel *int`, gate decoding on `ChannelAdmittedCondition == True`, require `1 <= *Channel < imex.maxChannels`, and forbid channel `0` in `mode: claim`.
- **Partition move safety (`domain_claim.go`):** Return a permanent `Prepare` error if `allocation.IMEXDomain != nodeCliqueID` or `CliqueID() == ""`, rather than warning and injecting a channel whose uniqueness is not guaranteed in the new clique.
- **Checkpoint and overlap checks (`device_state.go`, `prepared.go`, `types.go`):** Populate `CheckpointedDevice.ShareID` from `result.ShareID` (`checkpointv.go` already tags `ShareID` with `omitempty`, so no checkpoint schema bump is needed) and exempt `"domain"` allocations with distinct `ShareID`s in `validateNoOverlappingPreparedDevices` so concurrent sub-node PodGroups share a node.
- **Stale prepare guard (`device_state.go`):** Restrict `claimMatchesPreparedClaim` to `compute-domain.nvidia.com`-owned `status.allocation` entries so controller writes to `status.devices` do not defeat `PrepareAborted` detection.
- **ComputeDomain informer nil-guard (`computedomain.go`):** Skip starting the `ComputeDomain` CR informer in `mode: claim` and guard `m.informer != nil` (including `periodicCleanup`) while preserving `domains/<cdds.UID>` directory retention.

### Feature gate & graduation

- **Gate:** `ComputeDomainClaims` (`PreRelease: Alpha`, `Default: false`, `Version: 0.6`) on `compute-domain-controller` and `compute-domain-kubelet-plugin`.
- **Disabled behavior:** `resources.computeDomains.mode: claim` and `--compute-domain-mode=claim` fail fast; `mode: crd` is completely unaffected.
- **Enabled behavior:** Unlocks `resources.computeDomains.mode: claim` (default remains `crd`), so graduating `ComputeDomainClaims` to Beta (`Default: true`) does not switch existing CRD clusters on upgrade.
- **Gate composition:** `mode: claim` requires `ComputeDomainDaemonSet`, `ComputeDomainChannelReservations`, `ComputeDomainCliques`, and `IMEXDaemonsWithDNSNames` (the exact same gate set as `imex.daemonLifecycle: static` in `mode: crd`, leaving `ValidateFeatureGates()` unchanged). `NodeLocalFabricIPC` is rejected in `mode: claim`.
- **Alpha → Beta criteria:**
  - *Feature completeness:* All four implementation PRs landed with `activeNodes()` protection, controller leader election (`replicas=2`), and mode-switch guardrails.
  - *Interoperability:* Verified against `ComputeDomainDaemonSet` and `ComputeDomainChannelReservations` at Beta, JobSet/LWS `Workload`/`PodGroup` orchestration, and upstream `GenericWorkload`, `DRAWorkloadResourceClaims`, and `TopologyAwareWorkloadScheduling` at Beta/GA (`v1.38+`).
  - *Stability and soak time:* Unit, multi-node Kind, and real MNNVL BATS (`TEST_CD_MODE=claim-static`) suites green with at least one release soak on multi-rack GB200/GB300 clusters.
- **Beta → Stable criteria:** Multi-release production soak, documented CRD-to-claim migration procedure, NVL576 `maxNodesPerClique` and multi-rack topology validation, and upstream Kubernetes workload/DRA APIs at GA.

### Upgrade & downgrade

- **Upgrading `mode: crd` clusters:** No behavior, RBAC, DeviceClass, or CRD changes occur.
- **Upgrading within `mode: claim`:** Static IMEX daemons do not restart on Helm upgrades (`ComputeDomainDaemonSet`). `CheckpointedDevice.ShareID` already uses `omitempty` in `CheckpointV2`, preserving checkpoint checksums across plugin upgrades and rollbacks. Controller rolling restarts pre-seed `DomainSliceManager` before `StartController` (zero slice deletion) and rebuild `channelAssigner` from admitted claims before admitting new ones.
- **Switching between `mode: crd` and `mode: claim`:** In-place switching with running workloads is unsupported. Drain workloads and delete existing `ComputeDomain` CRs (or domain `ResourceClaim`s and `nvlink-domain-*` `ResourceSlice`s when switching back) before changing `resources.computeDomains.mode`. Startup warnings flag leftovers in either direction while keeping `mode: crd` RBAC unchanged.
- **Component version skew:** Roll the controller and kubelet plugins with leader election enabled (or `maxSurge: 0`). Because pods bind without binding conditions in `mode: claim`, kubelet plugins retry `Prepare` until the controller writes `ChannelAdmitted`.

### Environment floor

- **NVIDIA driver and hardware:** Driver `570.158.01` or later (same floor as `0002`), MNNVL-capable GPUs (for example GB200/GB300 NVL72 or NVL576) with Fabric Manager running, and at least `imex.maxChannels` IMEX channels per node.
- **Kubernetes minimum (manual shared claims):** Kubernetes `v1.34` or later serving `resource.k8s.io/v1` `resourceclaims` and `resourceslices`, with `DRAConsumableCapacity` (default from `v1.36`) and `DRAResourceClaimDeviceStatus` enabled.
- **Kubernetes minimum (`Workload` / `PodGroup` workflows):** Kubernetes `v1.37.0` or later (includes PR #140269 / commit `7825e69ccea` fixing PodGroup shared-claim handling) with `GenericWorkload` (Beta, default `false`) plus `--runtime-config=scheduling.k8s.io/v1beta1=true`, `DRAWorkloadResourceClaims` (Beta, default `false`), and `TopologyAwareWorkloadScheduling` (Alpha, default `false` in `v1.37`; Beta in `v1.38`). Multi-clique workloads optionally use `CompositePodGroup` (Alpha, default `false` in `v1.37`) with `--runtime-config=scheduling.k8s.io/v1alpha3=true`.

### Test plan

- **Unit (`make test`, `go test -race -cover ./...`):**
  - `pkg/featuregates/` and `pkg/imex/`: `ComputeDomainClaims` registration, `mode: claim` validation matrix (required gates, `static` requirement, fail-fast rejections), and strict `Channel *int` decoding rejecting omitted channel, channel `0`, and `ChannelAdmittedCondition != True`.
  - `cmd/compute-domain-controller/` (`domain_slice_test.go`, `domain_claim_test.go`, `controller_test.go`): `servesResource` startup failure when `resourceslices` or `resourceclaims` is missing, pre-seeding (`0` slice deletions at `SyncDelay=1ms`), DNS pool sanitization, unique channel assignment and exhaustion (`ChannelRejected`), restart `Restore()`, `activeNodes()` fail-closed cases and 0-node sentinel behavior with `nodesLosingDaemons()`, and leftover startup warnings.
  - `cmd/compute-domain-kubelet-plugin/` (`domain_claim_test.go`, `cdi_test.go`, `device_state_test.go`, `computedomain_test.go`): `daemon-0`-only publication, skipped `ComputeDomain` CR informer with `periodicCleanup` preserving `domains/<cdds.UID>`, `<uid>-domain` CDI spec/ID match, `CheckpointedDevice.ShareID` checksum round-trip, distinct-`ShareID` overlap exemption, driver-owned `claimMatchesPreparedClaim`, and permanent errors on `ChannelRejected` or clique mismatch.
- **Helm and static checks (`make check`, `make helm-lint`, `make check-generate`):** Exclusive rendering of `deviceclass-compute-domain.yaml`, omission of legacy channel DeviceClasses, conditional controller `resourceslices` RBAC, template-time fail-fast checks, and clean `check-generate`.
- **Mock NVML CI and multi-node Kind/envtest:** `.github/workflows/mock-nvml-e2e.yaml` (`hack/ci/mock-nvml/e2e-test.sh`) runs single-node CPU-only BATS and cannot run real multi-node IMEX daemons, so multi-node Kind/envtest on Kubernetes `v1.37.0+` covers manual shared claims, `PodGroup` and `CompositePodGroup` gang placement, replacement pod fencing, rolling controller/plugin restarts with zero slice deletion, and concurrent gang first-binding.
- **Real MNNVL BATS (`make bats-cd-modes`, `tests/bats/test_cd_modes.bats`, `tests/bats/test_cd_churn.bats`, `tests/bats/test_cd_mnnvl_workload.bats`):** Add `TEST_CD_MODE=claim-static` validating multi-node CUDA IMEX exchange, two sub-node 1/2-GPU PodGroups sharing one node with distinct channels and verified isolation, force-delete cleanup, and `ComputeDomainDaemonSet` `DeletionBlocked` and `UpdateBlocked`.

## Risks

- **Controller availability during `Prepare`:** Because `BindingConditions` are omitted in shared-daemon mode, pods wait in `ContainerCreating` while kubelet retries `Prepare` if the controller is unavailable; running workloads are unaffected.
- **Single active controller:** `DomainSliceManager` and `DomainClaimManager` assume one active controller writer; run with leader election enabled (or `maxSurge: 0` on single-replica deployments).
- **NVLink partition moves mid-claim:** If a node moves to a different NVLink partition after scheduling, `Prepare` fails permanently on `allocation.IMEXDomain != nodeCliqueID`, and already-running pods lose fabric when the static IMEX daemon restarts.
- **Controller `resourceslices` write privilege:** `mode: claim` grants cluster-wide `resourceslices` write verbs to the controller ServiceAccount. Scoping that RBAC to `mode: claim` preserves `mode: crd` least privilege, and an optional parallel `ValidatingAdmissionPolicy` can restrict the controller to `spec.driver == "compute-domain.nvidia.com"` and `spec.nodeName == ""`.
- **Fail-fast preservation:** The controller exits non-zero on missing `resource.k8s.io/v1` `resourceslices`/`resourceclaims` or invalid mode/gate combinations instead of running degraded.
- **Upstream Kubernetes and NVL576 limits:** `PodGroupSpec.ResourceClaims` is capped at `4`, `PodGroupSchedulingConstraints.Topology` is capped at `1`, `DRAPreemption` (KEP-5690) currently skips `PodGroup`s, `nodeSelector`, and shared (`ShareID != nil`) allocations, and `ComputeDomainDaemonSet.spec.maxNodesPerClique` defaults to an immutable `18`.
- **Per-Pod `ResourceClaimTemplate` misuse:** Referencing the template from individual Pods instead of a `PodGroup` or shared `ResourceClaim` succeeds silently and assigns each Pod its own isolated IMEX channel.

## Alternatives

- **Keep `ComputeDomain` CRs with static IMEX daemons (`mode: crd`):** Works on Kubernetes `v1.34+` without `PodGroup` APIs, but requires a custom CR per workload and gives `kube-scheduler` no shared-claim `nodeSelector` to fence gangs and replacement pods to one NVLink clique.
- **Build `mode: claim` on `perComputeDomain` IMEX daemons first:** Adds per-workload DaemonSet, node-label, and template orchestration that `static` bypasses, and limits each node to one workload at a time.
- **Side-by-side coexistence or separate binaries/driver name:** Coexistence conflicts with `nodeowner.go` label stripping, `CleanupManager`, `periodicCleanup`, and channel-0 handling; separate binaries duplicate controller/kubelet plumbing and fragment `compute-domain.nvidia.com`.
- **Configurable `--domain-topology-key` for `ResourceSlice` pools:** Requires rejecting one-to-many topology splits and resolving many-to-one NVML clique aliasing. Fixing pools to `nvidia.com/gpu.clique` matches hardware IMEX domains 1:1 while `PodGroup.spec.schedulingConstraints.topology` handles sub-clique rack packing independently.
- **Mirror static daemon readiness into `ResourceClaim.status.devices`:** Causes status write fan-out across every active claim in a clique during daemon restarts; `ComputeDomainDaemonSet.status` and `ComputeDomainClique` already report daemon health.
- **Watch cluster-wide Pods for `activeNodes()`:** Adds cluster-wide Pod watch overhead and risks removing static daemons from idle clique nodes needed by pending replacement pods.
- **Reject non-PodGroup `ResourceClaim`s:** Couples the driver to `scheduling.k8s.io` API group versions and prevents manual shared-claim testing on Kubernetes `v1.34+`.
- **Rebase the earlier `poc/nvlink-domain-claims` prototype:** That prototype targeted `perComputeDomain` daemons before `0001` and `0002` landed; rebuilding cleanly on `ComputeDomainDaemonSet` and `channelAssigner` avoids ~500+ lines of obsolete per-workload orchestration and incorporates the hardening fixes above.

## Drawbacks

- **Two mutually exclusive cluster modes:** Operators must choose `crd` or `claim` per cluster with no live in-place migration path, increasing test matrix and maintenance surface while both modes coexist.
- **Multi-gate dependency stack:** Full `PodGroup` workflows require three Alpha gates in this driver (`ComputeDomainClaims`, `ComputeDomainDaemonSet`, `ComputeDomainChannelReservations`) plus Alpha/Beta Kubernetes `v1.37` gates (`GenericWorkload`, `DRAWorkloadResourceClaims`, `TopologyAwareWorkloadScheduling`).
- **Split operational visibility:** Without a per-workload `ComputeDomain` CR, operators inspect `ResourceClaim.status.devices` for channel admission and `ComputeDomainDaemonSet.status` for clique daemon health rather than one combined object.
- **Coarse clique-level `UpdateBlocked` holdback:** Expanding claim `nodeSelector`s in `activeNodes()` blocks shrinking `ComputeDomainDaemonSet.spec.nodeSelector` for every node in a clique while any claim remains allocated there, including idle nodes.
- **Silent misuse on per-Pod templates:** Because any `ResourceClaim` targeting `compute-domain.nvidia.com` is accepted, attaching the template per Pod instead of per `PodGroup` gives each Pod a separate channel with no admission error.

## Open questions

- Should the Helm chart include a `ValidatingAdmissionPolicy` in `mode: claim` restricting the controller ServiceAccount's `ResourceSlice` writes to `spec.driver == "compute-domain.nvidia.com"` and `spec.nodeName == ""`, or defer it to Beta?
- Should `mode: claim` eventually support `imex.daemonLifecycle: hostManaged`, or remain `static`-only?
- Should the controller emit a Kubernetes Warning `Event` in addition to startup logs when it detects leftover `ComputeDomain` CRs in `mode: claim` or leftover `nvlink-domain-*` `ResourceSlice`s in `mode: crd`?
- What deprecation criteria and timeline should apply to `mode: crd` once `ComputeDomainClaims` and upstream `DRAWorkloadResourceClaims` reach GA?
