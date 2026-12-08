# control-plane

**Live site: [https://gerardrecinto.github.io/control-plane/](https://gerardrecinto.github.io/control-plane/)**

A small cloud control plane in Go: tenants declare databases, reconcilers make the cloud match, and the whole thing survives lost responses, deleted resources, a region outage and a leader that hangs. Standard library only.

```
go run ./cmd/cpdemo       # failure scenarios on a fake clock, about 1 second
go test -race ./...
```

## What is in it

| Piece | Where | What it does |
|---|---|---|
| Desired-state store | `internal/store` | Versioned objects, `generation` for spec changes, `resourceVersion` conflicts, finalizers, per-tenant quotas, watch stream |
| Fair work queue | `internal/queue` | One worker per key, repeated adds collapse, exponential backoff capped at 5 minutes, tenants served round robin |
| Reconciler | `internal/controller` | Level-triggered and idempotent: create, update in place, recreate after drift, region placement and failover, finalizer-based delete |
| Leader election | `internal/lease`, `internal/controller/replica.go` | Lease with TTL and a fencing token that only goes up |
| Fake cloud | `internal/cloud` | Transient errors, lost responses, region outages, out-of-band deletes, and rejection of stale fencing tokens |

## Requirement to code

| Requirement | Where |
|---|---|
| Control plane architecture, desired state, reconciliation loops | `controller.Reconcile`: reads desired and observed state, takes the next step, writes status only when it changed |
| Resource provisioning and lifecycle | create, in-place update, drift recreate, delete through a finalizer so a record never outlives its instance by being deleted first |
| Multi-tenant | per-tenant quota at admission, per-tenant round robin in the queue (`TestNoisyTenantDoesNotStarveOthers`), keys are `tenant/name` |
| Multi-region, HA, DR | `spec.regions` in preference order, sticky placement, failover to the next healthy region, old instance parked in `PendingDeletes` until its region returns, two replicas with one leader |
| Distributed systems | idempotency tokens (`TestLostCreateResponseDoesNotLeakAnInstance`), fencing (`TestLeaderFailoverAndFencing`), crash recovery from the store alone (`TestRestartedControllerConvergesFromStoreAlone`), dropped watch events covered by resync |
| Kubernetes and orchestration | same model as a Kubernetes controller, mapping below |

| Here | Kubernetes |
|---|---|
| `store` | API server and etcd: `resourceVersion`, `generation`, `metadata.finalizers`, `deletionTimestamp` |
| `Store.Watch` plus `ResyncAll` | informer with periodic resync |
| `queue` | client-go rate-limited workqueue (dirty and processing sets) |
| `Status.Conditions`, `ObservedGeneration` | status conventions on custom resources |
| `lease` | `coordination.k8s.io` Lease for leader election |

## Decisions

- **Level-triggered, not event-driven.** Reconcile never asks what changed, only what differs. A dropped event, a restart or a second leader costs one extra pass, never a missed change. The price is a read of the world on every pass.
- **Fencing at the cloud API, not only the lease.** A lease says who should lead, but a paused leader still believes it does. The cloud rejects a lower token, so the old leader's write fails even when its clock is wrong. This needs the provisioning API to check a token, which is the one thing you cannot assume of an external cloud. Against one that cannot, you narrow the window instead (short TTL, check the lease before each write) and accept it is not airtight.
- **Failover creates a new instance and does not move the old one.** It is the only option when the region is gone. The old instance is queued for deletion and removed when the region returns. It costs a second instance until then, and recovery of data is the provisioner's job (here it is simulated).
- **Placement is sticky.** A healthy database is never moved because an earlier region came back. Flapping back would be an outage we caused.
- **Delete blocks while the region is unreachable.** The finalizer stays so the instance cannot be orphaned. The cost is a stuck delete during an outage, visible in the object's phase.
- **Invalid specs fail once and are not retried.** Retrying cannot fix them. The object shows `Failed` until the spec changes.

## What is verified, and what is not

Verified: `go test -race ./...` (store, queue, lease, controller including the real-worker run loop) and `go run ./cmd/cpdemo`, both in CI.

Not real: the store and the lease are in memory in one process, so this shows the logic and the failure handling, not a distributed deployment. A real one puts both on a consensus store (etcd, or DynamoDB conditional writes) and runs replicas in separate regions. The cloud is a fake. Nothing here has run against a cloud API or a Kubernetes cluster.

Contributing: see [CONTRIBUTING.md](CONTRIBUTING.md). Good first issues are labelled.

MIT licensed.
