# AETHER

A small cloud platform built from scratch: its own containers, its own scheduler and its own replicated store. It runs a real application on three servers and keeps it running while you break them from the browser.

It starts containers without Docker, using Linux namespaces, OverlayFS and cgroups directly. Decisions are stored through [raft-kv](https://github.com/HarkeZ12/raft-kv), an earlier implementation of the Raft consensus algorithm. The Go code uses only the standard library.

[![Server 2 loses power and a replacement starts on server 1](docs/media/failover.gif)](docs/media/failover.mp4)

[Watch the full demo](docs/media/failover.mp4) (50 seconds, with sound).

## What it survives

Each failure was repeated five times under 20 requests per second from a signed-in client, with a minute of normal load before and after. See [all results and how they were measured](docs/results/README.md).

| Failure | Failed requests per run |
| --- | --- |
| A server loses power | 3 of 3079 |
| The Raft leader is killed | 0 |
| One voter is cut off from the others | 0 |
| 150 ms delay between two servers | 0 |
| CPU or memory pressure on a server | 0 |
| Traffic jumps from 20 to 100 requests per second | 0 |

After the power loss, requests failed for less than about a second, until the proxy stopped using the server. A replacement served traffic 8.3 seconds after the failure (median). The user stayed signed in.

## How a request travels

```mermaid
flowchart LR
    U[Browser or traffic generator] -->|HTTPS| P[Proxy]
    P --> R1[Ticket app on worker 1]
    P --> R2[Ticket app on worker 2]
    R1 --> D[(PostgreSQL)]
    R2 --> D
```

The proxy sends requests only to replicas that report ready and answer its own check. Raft is not on this path, so losing the majority stops changes but not users.

## How a replica gets its place

```mermaid
flowchart LR
    A[Agents on 3 workers] -->|report every 2 s| C[Controller and scheduler]
    C -->|1. save the new plan| V[(3 Raft voters)]
    V -->|2. a majority agreed| C
    C -->|3. assignments| A
    A -->|4. start or stop| K[Containers]
    S[Supervisor] -.->|breaks and repairs| A
```

An agent never starts anything that a majority has not agreed on. The supervisor that injects failures is a separate program, so it can repair the lab even if the controller is gone.

## Try it

You need Linux with KVM, Go 1.26, .NET 10, Docker, Multipass and about 3 GB of free memory. See [running the lab](deploy/lab/README.md).

## Where things are

| Path | Contents |
| --- | --- |
| `internal/runtime` | Containers: namespaces, images, limits, network, cleanup |
| `internal/agent` | Keeps a worker's replicas as assigned |
| `internal/control`, `internal/proxy` | Scheduler, API, dashboard events, routing |
| `internal/lab` | Failure injection and repair |
| `apps/tickets`, `apps/dashboard` | The application (C#) and the dashboard (JavaScript) |
| `docs` | [Architecture](docs/ARCHITECTURE.md), [API](docs/API.md), [measurements](docs/results/README.md) |

## Limits

- All three servers are VMs on one laptop. This shows survival of a lost server, not of a lost computer.
- There is one controller, one proxy and one database. If one of them fails, so does the service.
- One service at a time, and a new version replaces the old one with a short interruption.
- Images are trusted. The isolation limits accidents and is not meant for hostile code.
- Raft here has no PreVote: a voter that can send but not receive keeps forcing elections. [Measured here](docs/results/README.md#a-voter-that-can-send-but-not-receive).
