#!/usr/bin/env bash
# Prepares the ticket tracker for the lab: PostgreSQL in a container on this
# computer, and the application's image and database password on every worker.
# up.sh then deploys it. The VMs must exist, see deploy/worker/provision.sh.
#   deploy/lab/tickets.sh [lab directory]
set -euo pipefail
cd "$(dirname "$0")/../.."
lab=$(realpath "${1:-$HOME/aether-lab}")
address=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["workers"]["w1"].rsplit(".",1)[0]+".1")' "$lab/cluster.json")
image=tickets-v2
umask 077

# Reachable only on the VMs' private network. The application gets a role of its
# own, which owns its database and nothing else.
[ -e "$lab/postgres.password" ] || od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$lab/postgres.password"
password=$(cat "$lab/postgres.password")
if ! docker inspect aether-postgres >/dev/null 2>&1; then
	docker run -d --name aether-postgres --memory 256m -p "$address:5432:5432" -v aether-postgres:/var/lib/postgresql/data \
		-e POSTGRES_PASSWORD_FILE=/run/password -v "$lab/postgres.password:/run/password:ro" postgres:16-alpine >/dev/null
fi
docker start aether-postgres >/dev/null
sql() { docker exec -i aether-postgres psql -qAt -h 127.0.0.1 -U postgres -v ON_ERROR_STOP=1 "$@"; }
# The first start also initializes the database and restarts it once.
for _ in $(seq 100); do sql -c 'select 1' >/dev/null 2>&1 && break; sleep .3; done
if [ -z "$(sql -c "select 1 from pg_roles where rolname = 'tickets'")" ]; then
	echo "create role tickets login password '$password'" | sql
fi
[ -n "$(sql -c "select 1 from pg_database where datname = 'tickets'")" ] || sql -c 'create database tickets owner tickets'
echo "database ready at $address:5432"

stage=$PWD/bin/tickets-stage
rm -rf "$stage"; mkdir -p "$stage"; trap 'rm -rf "$stage"' EXIT
apps/tickets/publish.sh "$stage/app" >"$stage/log" || { cat "$stage/log"; exit 1; }
cp apps/tickets/image.json deploy/worker/build-image.sh "$stage/"
tar -C "$stage" -cf "$stage/app.tar" app image.json build-image.sh
sum=$(sha256sum "$stage/app.tar" | cut -d" " -f1)
secret="{\"ConnectionStrings__Tickets\":\"Host=$address;Database=tickets;Username=tickets;Password=$password;Maximum Pool Size=10\"}"
for n in 1 2 3; do
	(
		vm=aether-w$n
		echo "$secret" | multipass exec "$vm" -- sudo bash -c 'umask 077; cat >/etc/aether/secrets/tickets.json'
		if ! multipass exec "$vm" -- test -e "/var/lib/aether/images/$image"; then
			# A pipe into multipass exec loses the end of large files.
			multipass transfer "$stage/app.tar" "$vm":/home/ubuntu/tickets.tar
			multipass exec "$vm" -- sudo bash -c "set -e; cd /home/ubuntu
				trap 'rm -rf tickets.tar /tmp/tickets' EXIT
				echo '$sum  tickets.tar' | sha256sum --quiet -c
				mkdir /tmp/tickets; tar -xC /tmp/tickets -f tickets.tar
				bash /tmp/tickets/build-image.sh $image /tmp/tickets/image.json /tmp/tickets/app"
		fi
	) >"$stage/w$n.log" 2>&1 &
	pids[n]=$!
done
for n in 1 2 3; do
	wait "${pids[n]}" || { echo "aether-w$n:"; tail -20 "$stage/w$n.log"; exit 1; }
	echo "aether-w$n has $image"
done

python3 - "$lab/cluster.json" $image <<'P'
import json, sys
path, image = sys.argv[1:]
spec = json.load(open(path))
spec["catalog"]["services"] = [{"id": "tickets", "revision": 2, "image": image, "replicas": 2, "port": 8080,
                               "cpuMilli": 400, "memoryMiB": 192, "readinessPath": "/readyz"}]
json.dump(spec, open(path, "w"), indent=2)
P
echo "start the lab with deploy/lab/up.sh"
