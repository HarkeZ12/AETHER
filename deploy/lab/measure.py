#!/usr/bin/env python3
"""Measures how the running lab (deploy/lab/up.sh) handles each failure.

    measure.py <lab directory> <output directory> [--rounds 5] [--window 60] [--only action]

Every measurement is one traffic run of its own: `window` seconds of normal load,
a 20 s fault, the restoration, and `window` seconds after it. The scenarios take
turns, so that a slow change of the computer does not hit only one of them. Each
file holds what the client, the controller and this script saw. report.py reads them.
"""
import argparse, http.client, json, os, platform, ssl, subprocess, sys, threading, time, uuid

RATE, FAULT = 20, 20
ap = argparse.ArgumentParser()
ap.add_argument("lab"); ap.add_argument("out")
ap.add_argument("--rounds", type=int, default=5)
ap.add_argument("--window", type=int, default=60)
ap.add_argument("--only")
args = ap.parse_args()
tls = ssl.create_default_context(cafile=args.lab + "/pki/ca.pem")
cookie = ""


def call(method, path, body=None, key=None):
    global cookie
    conn = http.client.HTTPSConnection("127.0.0.1", 9443, context=tls, timeout=60)
    headers = {"Origin": "https://127.0.0.1:9443", "Content-Type": "application/json", "Cookie": cookie}
    if key:
        headers["Idempotency-Key"] = key
    try:
        conn.request(method, path, None if body is None else json.dumps(body), headers)
        res = conn.getresponse()
        data = res.read()
        if path == "/api/v1/session" and res.status == 204:
            cookie = res.headers["Set-Cookie"].split(";")[0]
        return res.status, json.loads(data) if data else None
    finally:
        conn.close()


def must(status, method, path, body=None):
    got, data = call(method, path, body, str(uuid.uuid4()))
    if got != status:
        raise SystemExit(f"{method} {path}: {got} {data}")
    return data


def cluster():
    return must(200, "GET", "/api/v1/cluster")


def healthy(c):
    return (c["quorum"] and c["leader"] and not c["experimentId"] and all(w["health"] == "ready" for w in c["workers"])
            and all(s["ready"] == s["desired"] for s in c["services"]))


def wait(check, limit, what):
    end = time.monotonic() + limit
    while not check():
        if time.monotonic() > end:
            raise SystemExit("timed out waiting for " + what)
        time.sleep(0.2)


def heartbeat():
    while True:
        try:
            call("POST", "/api/v1/session/heartbeat")
        except OSError:
            pass
        time.sleep(4)


def fault(action, c, run):
    """The target depends on the cluster's current state and is recorded."""
    busy = next(w["workerId"] for w in c["workers"] if w["replicas"])
    leader = c["leader"]
    follower = leader % 3 + 1
    a, b = sorted((leader, follower))
    return {"action": action, "durationSeconds": FAULT} | {
        "stopWorker": {"target": busy},
        "stopLeader": {"target": "current"},
        "isolateVoter": {"target": follower},
        "delayLink": {"target": f"link{a}{b}", "delayMs": 150},
        "cpuPressure": {"target": busy, "percent": 80},
        "memoryPressure": {"target": busy, "percent": 35},
        "trafficSpike": {"target": run, "rate": 100},
    }[action]


def measure(action, number):
    wait(lambda: healthy(cluster()), 60, "a healthy cluster")
    before = cluster()
    run = must(202, "POST", "/api/v1/runs", {"workload": "tickets.list", "rate": RATE, "durationSeconds": 600})["runId"]
    views, stop = [], threading.Event()

    def watch():
        last = None
        while not stop.wait(0.2):
            try:
                c = cluster()
            except (OSError, SystemExit):
                continue
            seen = {"leader": c["leader"], "term": c["term"], "quorum": c["quorum"], "generation": c["generation"],
                    "ready": c["services"][0]["ready"], "health": {w["workerId"]: w["health"] for w in c["workers"]}}
            if seen != last:
                views.append({"at": time.time()} | seen)
                last = seen

    watcher = threading.Thread(target=watch)
    watcher.start()
    time.sleep(args.window)
    body = fault(action, before, run)
    injected = time.time()
    op = must(202, "POST", "/api/v1/experiments", body)
    applied = time.time()
    path = "/api/v1/experiments/" + op["experimentId"]
    wait(lambda: must(200, "GET", path)["state"] in ("restored", "failed"), 150, "the restoration")
    if must(200, "GET", path)["state"] == "failed":
        raise SystemExit("restoration failed, the lab is locked")
    wait(lambda: healthy(cluster()), 60, "health after " + action)
    recovered = time.time()
    time.sleep(args.window)
    must(202, "DELETE", "/api/v1/runs/" + run)
    wait(lambda: must(200, "GET", "/api/v1/runs/" + run)["summary"], 15, "the summary")
    stop.set()
    watcher.join()
    with open(f"{args.lab}/traffic/run-{run}.jsonl") as f:
        requests = [json.loads(line) for line in f]
    result = {"action": action, "round": number, "request": body, "target": op["target"], "injected": injected, "applied": applied,
              "recovered": recovered, "before": before, "after": cluster(), "views": views,
              "run": must(200, "GET", "/api/v1/runs/" + run),
              "requests": [[r["completedAt"], r["durationMs"], r["outcome"], r["status"], r["replicaId"]] for r in requests]}
    name = f"{args.out}/{action}-{number}.json"
    with open(name + ".part", "w") as f:
        json.dump(result, f)
    os.rename(name + ".part", name)
    failed = sum(r["outcome"] != "success" for r in requests)
    print(f"{time.strftime('%H:%M:%S')} {action} {number}: {failed} of {len(requests)} failed", flush=True)


os.makedirs(args.out, exist_ok=True)
with open(args.lab + "/run/invite") as f:
    status, _ = call("POST", "/api/v1/session", {"token": f.read().strip()})
if status != 204:
    raise SystemExit("the invitation was used or expired: restart deploy/lab/up.sh")
threading.Thread(target=heartbeat, daemon=True).start()


def out(*cmd):
    return subprocess.run(cmd, capture_output=True, text=True).stdout.strip()


cpu = next((l.split(":")[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), "")
with open(args.out + "/environment.json", "w") as f:
    json.dump({"commit": out("git", "rev-parse", "HEAD"), "go": out("go", "version"), "host": platform.platform(), "cpu": cpu,
               "hostMemory": out("sh", "-c", "free -h | awk '/^Mem/{print $2}'"), "vms": "3, each with 1 vCPU and 768 MiB, on one computer",
               "workload": "tickets.list", "rate": RATE, "faultSeconds": FAULT, "windowSeconds": args.window,
               "started": time.strftime("%Y-%m-%dT%H:%M:%S%z")}, f, indent=1)
actions = ["stopWorker", "stopLeader", "isolateVoter", "delayLink", "cpuPressure", "memoryPressure", "trafficSpike"]
for number in range(1, args.rounds + 1):
    for action in actions:
        if args.only in (None, action) and not os.path.exists(f"{args.out}/{action}-{number}.json"):
            measure(action, number)
call("DELETE", "/api/v1/session")
