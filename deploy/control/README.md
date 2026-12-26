# Local controller

Run from the project root with an existing lab server identity and a dedicated client CA. The default listener is 127.0.0.1:8443. The server certificate must cover the address used by the client.

```sh
go run ./cmd/control -spec deploy/control/local.example.json \
  -cert "$SERVER_CERT" -key "$SERVER_KEY" -client-ca "$CLIENT_CA"
```

The example assigns two echo instances to w1. It describes the assignments only. A mock worker or the node agent must provide actual HTTP processes. The first request in [worker.json](../../docs/fixtures/worker.json) can enroll a mock worker. Use the cluster ID and generation returned by this controller for subsequent reports.

The private listener requires TLS 1.3 and a verified client certificate with exactly one DNS name. A worker uses `<workerId>.worker.aether` and posts to `/internal/v1/workers/{workerId}/report`. Only `generator.aether` may use `/demo/`. Keep all keys outside the repository.

The process loads one service at startup. Route membership requires a matching assignment, an accepted generation covering that placement, a fresh worker report and a successful readiness probe. Agent reports and quarantine records live in memory for this phase. A controller restart begins with an empty routing pool. This command does not start Raft, issue certificates or provide traffic run management.

## Local dashboard API

Add the following flags to the command above. Use a fresh file in a private directory outside the repository for each launch.

```sh
-browser 127.0.0.1:9443 -invite-file "$INVITE_PATH" -dashboard "$DASHBOARD_DIR"
```

Point DASHBOARD_DIR at the built-in dashboard files in apps/dashboard. Omit that flag for API-only tests. The browser listener is HTTPS on loopback only. Its certificate must cover the chosen hostname or IP. The private worker listener still requires a client certificate.

Use the invitation within five minutes. One invitation grants one session. The dashboard renews the 15-second lease every five seconds. After logout or expiry, start a new local session by restarting with a new invitation path. No remote fault controls are enabled.

The local controller has no live Raft data. Optional voters in the config map worker IDs to numeric voter IDs. Without a connected consensus source, leader is null, term is 0 and quorum is false. Run and experiment IDs stay null until the corresponding integrations.

## Three voters and one scheduler

Build and exercise the real Raft implementation locally without starting a VM. The integration test launches three processes on dynamically allocated loopback ports and removes only its own processes and test data.

```sh
deploy/control/build-voter.sh "$HOME/Projekti/raft-kv"
AETHER_VOTER_BIN="$PWD/bin/aether-voter" go test -race -count=1 -timeout=90s -run '^TestLabVoters$' -v ./internal/control
```

The build reads a Git archive of raft-kv at c11aa4782266a0b923cc6ff41a1d87c6ddc00061. It compiles the unmodified raft and kv packages with a lab-specific entry point. The upstream CLI binds wildcard addresses. This entry point binds inventory addresses and checks source IPs on both listeners. Loopback tests exercise Raft failure behavior only. They do not establish network separation.

### Disposable worker VMs

1. Replace the sample private IPs in voters.example.json, cluster.example.json and voter.nft with matching lab addresses. Use a separate management address. Keep the existing worker egress restrictions in place.
2. Inside each disposable guest, provision the binary at /usr/local/bin/aether-voter and the inventory at /etc/aether/voters.json. Install the service template and the guest firewall rules through VM provisioning. Validate the rules with `nft -c -f voter.nft` in the guest first. Do not load these rules on the laptop.
3. Start one service per VM, for example `aether-voter@1.service` on w1. Preserve the service state directory across restarts. Verify the manager can reach API port 8000, only peers can reach port 9000 and application traffic cannot reach either.
4. Generate temporary identities outside the repository with `deploy/control/lab-certs.sh "$NEW_PRIVATE_DIRECTORY" 10.50.0.1`, substituting the manager IP. Copy only the worker's own key, its certificate and the CA certificate to that worker. Keep ca.key off all guests. The generator and server each receive their own identity.
5. After election, use the local controller command with the cluster spec, the manager's private listen address and `-init-cluster` once on an empty lab. The generated cluster ID is stored in Raft. Omit that flag on every subsequent start. A missing catalog requires investigation. Never initialize over ambiguous state.
6. Use one scheduler process. Other writers are unsupported. Status polling supplies a dashboard estimate of quorum. Only a committed operation proves majority agreement. The scheduler pauses writes on uncertainty and reconciles the exact pending document through a committed read before attempting another write.

The sample spec is a deployment plan for the echo service. The image and real agents must be present before the application can serve traffic. Anti-affinity is a preference. A stateless duplicate can still exist temporarily on a disconnected worker.
