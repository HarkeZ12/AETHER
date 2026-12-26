# AETHER v1 architecture

[Wire contract](API.md) · [Example exchanges](fixtures/)

The first release runs two interchangeable HTTP replicas on three workers. A visitor can interrupt one worker under measured traffic, see which requests failed and verify that a ticket created before the interruption still exists.

## Deployment

```text
          Browser ── HTTPS ── gateway outside the failure targets
                               ├── /demo/* ── proxy ── ready replicas ── PostgreSQL
                               └── /api/v1/* ── control API ── event stream
                                                   │
       traffic generator ── /demo/*                ├── single scheduler ── raft-kv x 3
                                                   ├── worker reports and desired state
       independent lab supervisor ─────────────────┘
          │
          └── bounded experiments on the three disposable VMs
```

| Location | Processes | Failure scope |
| --- | --- | --- |
| Management host | Gateway, proxy, controller, generator, lab supervisor, dashboard | Outside the experiment. A host failure can interrupt the entire demo. |
| Worker VM w1, w2 or w3 | Node agent, runtime, one voter (1, 2 or 3), zero or more replicas | Powering off a VM also removes its voter. Stopping only the voter leaves the agent running. |
| Separate database service | PostgreSQL, durable ticket data and shared application key storage | Outside the targets. No database failover in v1. |

One host with three VMs tests guest failure. It cannot demonstrate survival of host loss. Place the lab supervisor outside the controller process so it can undo a fault after a controller crash. Only the supervisor may operate the VM manager. Never grant the browser, application or scheduler direct host controls.

## Component boundaries

| Component | Paths | Responsibility |
| --- | --- | --- |
| Runtime and agent | `cmd/aether`, `internal/runtime`, `internal/agent` | Run images, reconcile assigned replicas, report observed state |
| Control plane | `cmd/control`, `internal/control`, `internal/proxy` | Persist placements, serve both APIs, route traffic |
| Lab | `cmd/lab`, `internal/lab`, `deploy` | Provision the VMs, inject faults within limits and repair them |
| Application and measurement | `apps/tickets`, `apps/dashboard`, `tools/traffic` | Serve the ticket tracker, display the cluster, measure from the client's side |

The JSON contract is the boundary between components, so they need no shared language. Run privileged runtime tests only in disposable Linux VMs.

## Runtime layout

Start with one vCPU and 768–1024 MiB per guest. Initially advertise 1000 millicores and 384 MiB for applications. Measure guest, voter and agent overhead before increasing the load. Reserve stable private addresses across reboots. Run pressure experiments in a separate limited cgroup outside the agent's workload subtree.

`deploy/worker/build-image.sh` builds a read-only base at `/var/lib/aether/images/<alias>/rootfs/` with a sibling `image.json` following the [manifest example](fixtures/image.json). Only allow preinstalled aliases. The command and workdir are absolute paths inside the root. Run with the numeric non-root UID:GID in user. Pass args directly. The application listens on PORT. The builder includes all required runtime dependencies.

Inject AETHER_REPLICA_ID and PORT from the assignment. Read deployment secrets from the worker's root-only `/etc/aether/secrets/<serviceId>.json` at launch. For tickets, inject ConnectionStrings__Tickets for database access and shared key-ring storage. Use the same application identity across replicas. Never include secrets in the image, catalog, reports, snapshots, command arguments or logs.

### Lab network

- Use a worker-local private bridge. Map a stable port from 22000–22099 on the worker's private address to the assigned app port for the lifetime of each replica ID. Restrict incoming service connections to the proxy and local readiness checks.
- Allow workload-initiated connections only to the configured PostgreSQL IP and port. Deny access to voter, management and agent endpoints, including the local host. Allow replies to established connections. Test both successful database access and denied management access before the demo.
- Restrict the unauthenticated Raft-KV HTTP interface to the controller and authorized lab tooling. Only voter peers may reach the consensus ports. Worker agents and the generator use separate client certificates on the private gateway.
- The generator's private listener shares the visitor proxy pool and routing logic. Generator requests authenticate to the app independently and never consume the sole browser invitation.

## Follow one request

1. The gateway separates the private dashboard from the sample application. It authenticates the demo session and directs application requests to the proxy.
2. The proxy selects a ready replica in round-robin order, strips the demo prefix and forwards the request once. It supplies the request ID and returns the serving replica ID. A missing backend produces an explicit 503.
3. The application validates its own login cookie and reads or writes PostgreSQL. Both replicas use the same application identity and key ring. A ticket and its operation ID commit in the same transaction.
4. The generator records the client result, including timeouts. A request can time out after a write commits. Retrying with the same operation ID lets the caller resolve that uncertainty.

## Reconcile a deployment

The controller can run from a local service spec. With Raft, a single scheduler writes the complete small catalog to one Raft key. The proxy and API live in the same Go process for v1. The proxy reads an immutable routing snapshot without a Raft read per request.

1. On explicit first initialization, seed the catalog. Use a fresh clusterId only for explicit initialization. On restart, load the committed document and await fresh worker reports. A missing key after initialization or unreadable state stops placement changes. Never replace it automatically with an empty catalog. Avoid polling the catalog because reads enter the Raft log. Serve observations from the confirmed cache and fresh reports.
2. Keep healthy placements. For each missing slot, select a fresh worker with enough free CPU and memory. Prefer distinct workers, then fewer assigned replicas, then worker ID. Reserve pending allocations before placing the next slot. Leave a slot pending if capacity is exhausted.
3. Serialize changes, increment the global generation, validate the encoded size and commit the complete document. Return assignments only after confirmation. On timeout, suspend writes, read back through quorum and compare generation and content. Retry only the identical pending document while unresolved. Stop on conflicting content. Never run overlapping schedulers.
4. Agents pull complete worker-specific sets through reports. Persist cluster identity, VM boot identity, accepted set and generation atomically before acting. After guest reboot, await a valid current assignment before starting any processes. After an agent-only restart, adopt surviving processes. Quarantine conflicts as defined in the API. A removed slot stays removed even if a delayed message arrives.
5. Publish only endpoints matching current placement, worker, replica incarnation and readiness. Agents bind app ports from a configured private range. Resolve addresses from inventory. Remove a failed endpoint on a connection failure, failed probe or expired report. Failed readiness alone never restarts the process. Withdraw a route before issuing a removal. Never accept arbitrary upstream URLs.
6. After a partition, a disconnected replica may continue executing. Route only to the current incarnation. On return the old worker reconciles to its new set. Restrict the lab to stateless replicas and idempotent application writes. Generations alone cannot fence external side effects.

## Failure expectations

| Trigger | Expected behavior | Evidence |
| --- | --- | --- |
| Application exit | Agent restarts the assigned process with backoff. Proxy uses surviving replicas. | Changed process instance, same placement, request outcomes |
| Worker VM off | Expire its report, replace the lost slot on the spare after a committed change. | Last heartbeat, route withdrawal, assignment and readiness times |
| Leader process stopped | Remaining voters elect a leader. Existing healthy routes can serve during the election. | Old and new voter IDs, term and observed write interruption |
| Quorum lost | Freeze placement changes. Retain confirmed routes only while health and reports remain fresh. | No new generation, explicit degraded status |
| Scheduler restart | Reload committed state, require fresh observations, avoid duplicate placements. | Same service inventory and generation until a real change |
| Browser disconnect | Supervisor restores the lab independently of the UI. | Restoration log and clean baseline check |
