#!/usr/bin/env bash
# Runs the lab on this computer: supervisor, controller and traffic generator.
# Needs the VMs from deploy/worker/provision.sh. No root is used here.
#   deploy/lab/up.sh [lab directory]     Ctrl+C stops it and restores the VMs
set -euo pipefail
cd "$(dirname "$0")/../.."
lab=$(realpath "${1:-$HOME/aether-lab}")
bin=$lab/bin; run=$lab/run
umask 077
mkdir -p "$bin" "$run" "$lab/traffic"
exec 9>"$run/lock"
flock -n 9 || { echo "the lab is already running"; exit 1; }
go build -o "$bin/" ./cmd/control ./cmd/lab ./tools/traffic/cmd/aether-traffic
rm -f "$run/invite"
if [ -e "$lab/postgres.password" ]; then docker start aether-postgres >/dev/null; fi # only once tickets.sh has run

pids=()
stop() {
	trap - EXIT INT TERM
	# The supervisor goes last: it restores the VMs.
	for pid in "${pids[@]:1}" "${pids[0]}"; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done
}
trap stop EXIT; trap 'exit 130' INT TERM

# setsid keeps Ctrl+C from reaching them directly and out of order.
setsid "$bin/lab" -spec "$lab/cluster.json" -socket "$run/lab.sock" -journal "$run/journal.json" >>"$run/lab.log" 2>&1 9>&- & pids+=($!)
echo "waiting for the supervisor (it may be restoring the VMs)"
until grep -qs . <(ls "$run/lab.sock" 2>/dev/null) && curl -s -o /dev/null --unix-socket "$run/lab.sock" http://lab/experiment; do
	kill -0 "${pids[0]}" 2>/dev/null || { tail -3 "$run/lab.log"; exit 1; }
	sleep .2
done
setsid "$bin/control" -listen 10.97.0.1:8443 -spec "$lab/cluster.json" -cert "$lab/pki/server.pem" -key "$lab/pki/server.key" \
	-client-ca "$lab/pki/ca.pem" -browser 127.0.0.1:9443 -invite-file "$run/invite" -dashboard apps/dashboard \
	-lab "$run/lab.sock" -deploy >>"$run/control.log" 2>&1 9>&- & pids+=($!)
AETHER_TLS_CERT=$lab/pki/generator.pem AETHER_TLS_KEY=$lab/pki/generator.key AETHER_TLS_CA=$lab/pki/ca.pem \
	setsid "$bin/aether-traffic" -control-url https://10.97.0.1:8443 -target-url https://10.97.0.1:8443 -fixed-path /demo/ \
	-raw-dir "$lab/traffic" >>"$run/traffic.log" 2>&1 9>&- & pids+=($!)
until [ -s "$run/invite" ]; do
	kill -0 "${pids[1]}" 2>/dev/null || { tail -3 "$run/control.log"; exit 1; }
	sleep .2
done
echo "open this link, valid once and for 5 minutes:"
echo "https://127.0.0.1:9443/#code=$(cat "$run/invite")"
wait -n "${pids[@]}" || true
echo "one of the programs ended, see $run/*.log"
