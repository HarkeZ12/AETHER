# Measured results

Measured on 2026-12-25 with [measure.py](../../deploy/lab/measure.py) and computed from raw client records with [report.py](../../deploy/lab/report.py). Every scenario ran five times, taking turns with the others: 60 seconds of normal load, a 20-second fault, the repair, and 60 more seconds.

- **Load:** a signed-in client lists tickets 20 times per second, whether or not earlier ones have finished. Nothing is retried.
- **Computer:** one laptop, Intel Core i5-8265U, 7.1 GiB of memory, Linux 7.0. Three VMs with 1 vCPU and 768 MiB each. The database, proxy and client run on the laptop itself.
- **Version:** `1b56971`, except the isolated voter, which was measured again at `4ea64e3` after the bug fix below.
- **Tables:** the median, with the smallest and largest value in brackets. Times are in seconds from the request for the fault. A dash means that it did not happen.

### What the client saw

| Fault | Runs | Failed | Requests | Last failure | Longest gap between successes |
| --- | --- | --- | --- | --- | --- |
| stopWorker | 5 | 3 | 3079 (3079–3080) | 0.84 (0.68–1.05) | 0.10 |
| stopLeader | 5 | 0 | 2819 (2819–2820) | – | 0.05 (0.05–0.06) |
| isolateVoter | 5 | 0 | 2820 (2820–2839) | – | 0.05 (0.05–0.06) |
| delayLink | 5 | 0 | 2820 (2819–2820) | – | 0.05 (0.05–0.06) |
| cpuPressure | 5 | 0 | 2819 (2819–2820) | – | 0.05 |
| memoryPressure | 5 | 0 | 2820 | – | 0.05 (0.05–0.06) |
| trafficSpike | 5 | 0 | 4419 (4418–4419) | – | 0.06 (0.05–0.06) |

### What the platform did

| Fault | Runs | Route removed | Replacement serving | Another voter leads | Terms used | Fault to healthy lab |
| --- | --- | --- | --- | --- | --- | --- |
| stopWorker | 5 | 0.8 (0.6–0.9) | 8.3 (8.0–9.9) | – | 0 | 34.5 (34.3–34.7) |
| stopLeader | 5 | – | – | 4.1 (3.0–4.9) | 1 (1–2) | 21.2 (21.1–21.9) |
| isolateVoter | 5 | – | – | 21.7, in 1 of 5 | 9 (9–11) | 21.7 (21.3–21.8) |
| delayLink | 5 | – | – | – | 0 | 21.1 (21.0–21.3) |
| cpuPressure | 5 | – | – | – | 0 | 21.0 (21.0–21.2) |
| memoryPressure | 5 | – | – | – | 0 | 21.0 |
| trafficSpike | 5 | – | – | – | 0 | 21.3 (21.3–21.5) |

### Latency of successful requests, ms

| Fault | Runs | P50 before | P50 during | P50 after | P99 before | P99 during | P99 after | Requests per second during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| stopWorker | 5 | 2 | 2 | 2 | 2 (2–3) | 29 (6–54) | 47 (3–62) | 19.9 (19.9–20.0) |
| stopLeader | 5 | 2 | 2 | 2 | 2 (2–3) | 3 (2–3) | 2 | 20.0 |
| isolateVoter | 5 | 2 | 2 | 2 | 2 (2–58) | 3 (2–3) | 2 | 20.0 |
| delayLink | 5 | 2 | 2 | 2 | 2 | 2 | 2 | 20.0 |
| cpuPressure | 5 | 2 | 2 | 2 | 2 | 3 (3–4) | 2 | 20.0 |
| memoryPressure | 5 | 2 | 2 | 2 | 2 | 2 | 2 | 20.0 |
| trafficSpike | 5 | 2 | 2 (1–2) | 2 | 2 | 2 | 2 | 96.4 (96.2–96.8) |

Failures outside a fault's time: 0. Runs whose raw client log matches the controller's summary: 35 of 35.

"Fault to healthy lab" includes the 20 seconds of the fault itself. After a stopped worker it also includes booting the VM again.

## What this shows

- **Only the loss of a whole server reaches users.** Three requests per run hit the dead server and failed after 250 ms each. The proxy then stopped using it, 0.8 seconds after the request to cut the power. Most of that time passes before the VM is actually off.
- **Moving traffic and replacing the replica are different things.** Traffic moved in under a second. The replacement took 8.3, about six of which are the deliberate wait before a silent server counts as lost.
- **The first requests to a replacement are slower.** The 99th percentile rose from 2 to 29 ms during the fault. The likely reason is that a new .NET process compiles its code on first use, but this was not examined separately.
- **Raft trouble does not reach users**, because requests do not pass through it. A new leader was confirmed after 4.1 seconds.
- **No limit was found.** 100 requests per second is the lab's maximum and did not slow it down. This says nothing about higher loads.

## A bug that the measurements found

While a voter is cut off, it keeps starting elections alone and raises its own term. The controller trusted only the highest term it saw. It therefore reported a lost majority, although the other two voters had a leader, and would not have moved a replica during that time. No request failed, so only the recorded cluster state showed it.

| | Without a confirmed leader during the 20 s fault |
| --- | --- |
| Before, five runs | 16.9 to 17.2 s |
| After, five runs | 0 s |

Checked once more with a second failure at the same time: with one voter isolated and one agent stopped, the new placement was committed and its replica was ready 13.3 seconds after the isolation began.

## A voter that can send but not receive

This repeats a problem recorded in the raft-kv README. A firewall rule let one voter send to the others but dropped what they sent to it. It never heard the leader, so it kept asking for elections. It could not win, because it was missing recent entries, but its higher term forced the healthy leader to step down each time. One run, one write every half second:

| | Failed Raft writes | Failed user requests |
| --- | --- | --- |
| Normal, 10 s | 0 of 20 | 0 of 173 |
| One-way link, 25 s | 20 of 35 | 0 of 144 |
| Repaired, 8 s | 0 of 16 | 0 of 138 |

The same leader lost and regained its place six times. A full cut is less harmful than half a cut, since a fully isolated voter cannot disturb anyone until it returns. Raft's PreVote extension addresses this: a voter first asks whether it could win and raises its term only then. raft-kv does not have it, and v1 keeps raft-kv unchanged.

## Raw data

`raw.tar.gz` holds every request, event and cluster change of all 40 runs, including the five from before the fix. To compute the tables again:

```sh
tar -xzf docs/results/raw.tar.gz -C /tmp && deploy/lab/report.py /tmp/results
```
