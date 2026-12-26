# AETHER v1 wire contract

[Architecture](ARCHITECTURE.md) · [Example exchanges](fixtures/)

All paths below are absolute. Use HTTP with UTF-8 JSON except for the event stream. Field names are case-sensitive. Timestamps are UTC RFC 3339. Durations are milliseconds. IDs are opaque strings except for numeric voter IDs, generations and event sequence numbers. Examples contain synthetic data. Proposed timeouts and limits are configurable lab defaults, not measured performance.

## Shared rules

- The gateway serves the dashboard at `/` and the sample app at `/demo/`. The browser uses a same-origin secure session cookie. A one-time invitation is exchanged through `POST /api/v1/session` with `{"token":"example"}`. Return 204 and set a Secure, HttpOnly, SameSite=Strict cookie named `aether_session` at `/`. Unauthenticated API requests, including `GET /api/v1/cluster`, return JSON 401 without redirects. Never log tokens. Reject reused or expired invitations with 401 and a second active session with 409. Verify the origin of browser mutations. End the session and request restoration on `DELETE /api/v1/session`.
- Controller and generator exchange runId, experimentId and streamId as strings. Only authenticated workers and the generator can use their respective private endpoints. Bind identity to a configured worker or generator using mutual TLS. Only the private mTLS listener accepts internal paths. The generator identity can also use `/demo/*` on that listener through the same proxy as visitors. It never acquires or renews a browser session. It must log in to the app with its own synthetic account.
- Return a unique `X-Request-ID` for every attempt. Require `Idempotency-Key` on ticket writes and traffic or experiment starts. Within the same caller, route and key, replay the original result for the same payload. Return 409 for changed payloads. Persist ticket keys with their records. Retain control operation IDs for the full session across controller restarts. Reconcile active operations with the supervisor before accepting new starts.
- Errors use `{"code":"NO_READY_REPLICA","message":"No healthy replica","retryable":true}`. Use 400 for invalid input, 401 for missing credentials, 403 for disallowed actions, 404 for unknown IDs, 409 for conflicts, 429 for rate limits, 503 for unavailable dependencies and 504 for upstream timeout. A client timeout has no HTTP status. Retry a mutation only with its original key.

## Private worker exchange

[Worker fixture](fixtures/worker.json) contains a catalog and ordered exchanges. Each exchange is one request body, one response body and a local expected outcome. A null response denotes a local timeout. A null request replays a delayed response from the indicated sequence. The example assumes slot tickets-1 moved to w3 at generation 8.

The scheduler persists the complete catalog with `PUT /kv/aether-state-v1` and recovers it with `GET /kv/aether-state-v1`. The PUT body is the raw JSON document. The existing Raft-KV GET response wraps that document as a JSON string in `value`. Check `found` and decode once. Reject documents over 1,048,576 encoded bytes before PUT. Use each voter's `GET /status` for observations. If leadership is uncertain, report a null leader.

| Catalog field | Meaning |
| --- | --- |
| clusterId | Random identifier created once during explicit initialization and retained across restarts |
| generation | Positive integer increased once per committed catalog change |
| services[] | Unique id, revision, approved image alias, desired replica count, application port, CPU millicores, memory MiB and readiness path |
| placements[] | Stable slot, service ID, worker ID and replica ID unique to this placement. Moving a slot or changing a service revision creates a new replica ID. Each revision fixes its image, resource limits, port and readiness path. Replica count alone may change without restarting retained placements. |

**POST /internal/v1/workers/{workerId}/report** · Send immediately on startup, after state changes and at least every 2 seconds. Coalesce changes while a report is in flight. Count a worker as stale after 6 seconds without a fresh report using controller receipt time. Serialize report calls per agent. A new agent process uses a new bootId and increasing seq within that boot. Check report ordering before processing conflict evidence. For a lower seq on the active bootId or any retired bootId, return HTTP 409 with code `STALE_REPORT` and retryable false. Discard the report without refreshing liveness, changing assignments or quarantining the worker. The agent drops that attempt and keeps its accepted state. Only the active process continues with a fresh report. A duplicate of the latest identical report may receive the current response but must not extend freshness.

HTTP 409 with `ASSIGNMENT_CONFLICT` instead indicates quarantine. Keep the diagnostic until operator resolution. See [ordering cases](fixtures/report-order.json) and [conflict cases](fixtures/recovery.json).

Report configured allocatable capacity (cpuMilli and memoryMiB), last accepted generation (0 on a new VM) and all observed replicas. A process restart changes instanceId. States are starting, running, backoff or stopped. A missing port is null. Mark ready only when running and the application readiness check succeeds. Retry failed starts and unexpected exits with exponential delays from 1 to 30 seconds. Failed readiness alone never restarts a process.

Every replica includes restarts (attempts after initial launch) and lastExit (null initially, otherwise reason, exitCode and at). Reasons are exited, oomKilled, startFailed and imageMissing. Confirm OOM using cgroup evidence. Use null exitCode and instanceId when no process started. Expose both diagnostics and worker conflict in the snapshot.

### Activation and recovery

Workers send clusterId (null before enrollment), bootId (agent process), vmBootId (guest boot), acceptedGeneration and conflict. Store vmBootId, clusterId, generation and desired set atomically after validation. A new worker enrolls only with its authenticated controller. On an agent-only restart, adopt surviving processes and reconcile the accepted set. After a VM reboot, start nothing until a fresh, valid 200 confirms the current cluster and a non-stale generation. Persist this waiting state across further agent restarts by retaining the previous vmBootId until confirmation.

On cluster mismatch or different assignments at an equal generation, keep local state unchanged. Include the offending {clusterId, generation} in conflict on the next report. Otherwise conflict is null. Quarantine a conflicting worker from routing and placement, return 409 with code ASSIGNMENT_CONFLICT and retain the diagnostic until operator resolution. Only explicit lab reprovisioning clears old membership when recreating the catalog. Routine Restore Cluster preserves it. See [recovery scenarios](fixtures/recovery.json).

Return 200 with clusterId, generation and a complete assignments array. Each assignment embeds its service spec. An empty array means stop all managed replicas. On 503, timeout or missing response keep the previously accepted set and retry on the next interval. Ignore lower generations. Reconcile identical repeats. Reject a different set with the same generation and report a conflict. During quorum loss the controller may return the last confirmed set. Without one, return 503.

Before sending a removal, withdraw the corresponding route. Stop the old process with SIGTERM, allow up to 10 seconds, then use SIGKILL if needed. Release its port after cleanup. The worker maps an approved alias to a local [image manifest](fixtures/image.json) as specified in the [runtime layout](ARCHITECTURE.md#runtime-layout).

The proxy probes the registered private port at the service readiness path every 2 seconds with a 1 second timeout. Require both an affirmative agent report and a successful probe. Withdraw on failure. Use a 250 ms connection timeout on the private network. Remove a route on the first transport connection failure and require a fresh successful probe before readmission. Ordinary HTTP application errors alone do not evict a replica. Reject unknown worker IDs and ports outside 22000–22099.

## Application and proxy

The proxy strips `/demo` and forwards `X-Forwarded-Prefix: /demo`. The app uses that prefix for links and cookie paths. Strip visitor-supplied forwarding headers. Forward only `tickets_auth` to the application. Relay only that application cookie back, including expiration on logout. Both cookies use Secure, HttpOnly and SameSite=Strict. The application must set Path=/demo/ and omit Domain. Return `X-Replica-ID` for routed responses. Never automatically retry a write at the proxy.

| Method and public path | Request | Success |
| --- | --- | --- |
| GET /demo/readyz | No app login required | 200 with {"ready":true} when database access works, otherwise 503 |
| POST /demo/api/login | username and password | 204 with application cookie scoped to /demo/ |
| GET /demo/api/me | Application session | 200 with {"username":"guest"} or JSON 401 |
| POST /demo/api/logout | Application session | 204 and expire tickets_auth |
| GET /demo/api/tickets | Signed-in user | 200 with {"items":[]} or populated ticket list |
| POST /demo/api/tickets | title | 201 with ticket |
| PATCH /demo/api/tickets/{id} | title or status | 200 with updated ticket |

A ticket has id, title and status (open or closed). A write uses a database uniqueness constraint on user, method plus concrete upstream path (e.g. `PATCH /api/tickets/t1`) and idempotency key. In the same transaction as the mutation, store the request body digest over the exact bytes, response status and JSON. Replay only on a matching digest. A changed body returns 409. A retry after losing the first response returns the original ticket. See [ticket retry](fixtures/ticket.json).

## Dashboard and events

**GET /api/v1/cluster** returns the current [dashboard snapshot](fixtures/dashboard.json). Use the snapshot's streamId and cursor to subscribe to `GET /api/v1/events?streamId=s1&after=40`. The server sends `text/event-stream` with an integer id and one JSON data line per event.

```text
id: 41
data: {"seq":41,"at":"2026-12-25T12:00:01Z","type":"experiment.started","target":"w1","runId":"r1","experimentId":"e1"}

```

Sequence numbers increase within a stream. Ignore duplicates. On a gap, restart, expired cursor or stream change, fetch a fresh snapshot and reconnect. Send a reset event for an invalid cursor. Emit a heartbeat at least every 5 seconds. Mark the view stale after 10 seconds without an event. Apply traffic.sample directly from payload without fetching the cluster. Heartbeats only refresh liveness. Refetch the snapshot for topology, experiment and run state changes. On page load or reset, fetch the active run history and merge buffered events by (streamId, seq) and samples by (runId, sample.seq). Use the event seq for the SSE cursor, never the sample seq. See [stream examples](fixtures/stream.json).

Types include heartbeat, worker.stale, worker.ready, worker.degraded, worker.updated, route.removed, route.added, assignment.committed, replica.ready, raft.leaderChanged, run.started, run.finished, traffic.sample, experiment.started, experiment.restoring, experiment.restored, experiment.failed and reset. Use route.added only after the proxy admits traffic. Use null for unrelated run or experiment IDs. The server stamps timeline entries on receipt. Measure client latency locally with a monotonic clock.

## Traffic

[Traffic fixture](fixtures/traffic.json) defines start, sample and summary bodies. Use one active run. The generator uses a dedicated synthetic account and a configured private mTLS gateway address. Never accept arbitrary URLs. Use a fixed private test endpoint for phase 3 proxy checks. Starting in phase 5 the workload is authenticated ticket listing. Run write retries separately.

| Method and path | Behavior |
| --- | --- |
| POST /api/v1/runs | Accept workload tickets.list, 1–100 requests per second and 1–600 seconds. Return 202 and run ID. |
| GET /internal/v1/traffic | Generator polls every second. Return 200 with the active run ID, workload, rate and deadline, or 204 to stop. Stop locally at the deadline, on lost authorization or after 3 seconds without a valid poll. |
| POST /internal/v1/runs/{id}/samples | Send one completed window per second. Deduplicate by run ID and seq. Return 204. |
| POST /internal/v1/runs/{id}/summary | Submit the final summary after draining requests. Return 204. |
| DELETE /api/v1/runs/{id} | Request stop. Return 202 even on repeat. |
| GET /api/v1/runs/{id} | Return 200 with runId, state, samples[], timeline[] and summary (null until finished). Return state running, draining, finished or failed. Include streamId on each timeline entry. Exclude heartbeat and traffic.sample events from timeline. Preserve this JSON for download throughout the session. |

For a repeated runId, update rate in place. A spike changes neither the deadline nor sample numbering. When the fault expires, revert to the original rate and continue the same run. A full manual reset stops the run. Commands carry requestTimeoutMs (default 2000) and maxInFlight (default 32). Skip arrivals at the limit and count them as skipped, outside completed requests. A client deadline expiry counts as timeout. An HTTP 504 counts as an error. Each sample includes byReplica counts from X-Replica-ID for all completions, using unknown when absent. Omitted replica IDs have zero completions.

Each completion counts once as success (2xx), timeout or error (including connection failures). Throughput is completions per elapsed second. Compute nearest-rank percentiles over raw completion durations including failures. Never average window percentiles. Use null when no requests completed. Save raw per-attempt data with request ID, replica ID when known, duration and outcome for verification. Include firstSuccessAt (UTC or null) and lastSuccessAt in each sample. For exact recovery timing, retain the raw UTC completion timestamps and correlate them with the fault timestamp on the management host.

## Experiments

[Experiment fixture](fixtures/experiments.json) gives accepted request shapes. Only one experiment may be active. Require a healthy baseline, authenticated session and an independent supervisor with a persisted restoration deadline. Reject unknown fields and targets. A fault lasts 1–60 seconds at most.

| Action | Target | Bound |
| --- | --- | --- |
| stopWorker | w1, w2 or w3 | One disposable VM |
| stopLeader | current | Resolve and record the current voter once. Reject unknown leadership. |
| isolateVoter | 1, 2 or 3 | Only that voter's lab peer links |
| delayLink | Preconfigured lab link ID | 1–500 ms |
| cpuPressure | Worker ID | 1–80 percent of lab CPU allocation |
| memoryPressure | Worker ID | 1–70 percent of lab memory allocation |
| trafficSpike | Active run ID | Raised rate up to 100 requests per second, bounded by run deadline |

- `POST /api/v1/experiments` returns 202 with the accepted operation. Replaying a key never extends the deadline or reselects a leader.
- `GET /api/v1/experiments/{id}` returns 200 with state (pending, active, restoring, restored or failed), concrete target and deadline.
- `POST /api/v1/restore` with an empty object returns 202. It is safe to repeat. Cancel pressure and traffic, restore VM and voter state, clear lab network changes and timers, and verify baseline health before reopening access.
- `POST /api/v1/session/heartbeat` returns 204. Renew every 5 seconds. After 15 seconds without renewal, restore automatically. The supervisor enforces the earlier of lease expiry and the fault deadline. Failed restoration locks the lab for operator review.
