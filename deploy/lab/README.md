# Running the lab

Everything runs on one computer: three Multipass VMs as workers, and the controller, supervisor, traffic generator, dashboard and PostgreSQL beside them. The lab directory holds private keys and passwords, so keep it outside the repository.

```sh
deploy/worker/provision.sh ~/aether-lab ~/Projekti/raft-kv   # once: VMs, certificates, agents, voters
go run ./cmd/control ... -init-cluster                       # once: provision.sh prints the full command
deploy/lab/tickets.sh ~/aether-lab                           # once: database and application image
deploy/lab/up.sh ~/aether-lab                                # every time: prints a link that signs you in
```

Ctrl+C stops the programs and restores the VMs. Then stop the VMs and the database with `multipass stop aether-w1 aether-w2 aether-w3` and `docker stop aether-postgres`.

The browser warns about the certificate, because it comes from the lab's own CA. The certificates are valid for three days.

| File | Purpose |
| --- | --- |
| `up.sh` | Starts the supervisor, the controller and the traffic generator |
| `tickets.sh` | PostgreSQL in a container on the VMs' private network, the image and its password on every worker |
| `measure.py` | Repeats every failure under load and saves what was seen |
| `report.py` | Turns those files into tables |

Logs are in `run/` of the lab directory, raw client records in `traffic/`. If a restoration fails, the lab stays locked: read `run/lab.log`, fix the cause and press "Repair now".

To change the application, install its image under a new alias, then raise `revision` in `cluster.json` and start again. All old replicas stop before new ones start. There is no rolling update in v1.
