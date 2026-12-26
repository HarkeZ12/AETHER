#!/usr/bin/env bash
# Create or update the lab's three worker VMs. Run as a normal user on the laptop.
# Usage: provision.sh <lab directory outside the repository> <raft-kv checkout>
#
# The lab directory gets the certificates (valid for 3 days) and the controller's
# configuration. To renew the certificates, delete its pki directory and run this
# again. Replicas keep running through an update.
set -euo pipefail

if [ $# -ne 2 ]; then
	sed -n '2,3s/^# //p' "$0" >&2
	exit 2
fi
mkdir -p "$1"
lab=$(cd "$1" && pwd -P) raft=$(cd "$2" && pwd -P)
cd "$(dirname "$0")/../.."
case $lab/ in "$(pwd -P)"/*) echo "the lab directory will hold private keys: keep it outside the repository" >&2; exit 1 ;; esac
umask 077

echo "building"
stage=$PWD/bin/lab # the multipass snap can read neither /tmp nor hidden directories
rm -rf "$stage"
mkdir -p "$stage/common"
trap 'rm -rf "$stage"' EXIT
export CGO_ENABLED=0
go build -trimpath -o "$stage/common/aether" ./cmd/aether
go build -trimpath -o "$stage/common/echo" ./deploy/worker/echo
deploy/control/build-voter.sh "$raft"
cp bin/aether-voter deploy/worker/{setup-worker.sh,aether-agent.service,aether-voter-firewall.service,echo/image.json} \
	deploy/control/aether-voter@.service "$stage/common/"

echo "starting the VMs"
for n in 1 2 3; do
	(
		vm=aether-w$n
		if ! multipass info "$vm" >/dev/null 2>&1; then
			multipass launch --name "$vm" --zone zone1 --cpus 1 --memory "${MEMORY:-768M}" --disk 6G 26.04
		fi
		multipass start "$vm"
		# 2 means finished with warnings, as after some reboots.
		multipass exec "$vm" -- cloud-init status --wait || [ $? = 2 ]
	) >"$stage/vm$n.log" 2>&1 &
	pids[n]=$!
done
for n in 1 2 3; do
	wait "${pids[n]}" || { echo "aether-w$n:" >&2; cat "$stage/vm$n.log" >&2; exit 1; }
done

# All three must share one network. The laptop is its first address.
prefix=$(multipass info aether-w1 --format csv | tail -1 | grep -oE '([0-9]+\.){3}[0-9]+' | head -1 | cut -d. -f1-3)
for n in 1 2 3; do
	multipass exec "aether-w$n" -- ip -o -4 addr | grep -q "inet $prefix\." || { echo "aether-w$n is not in $prefix.0/24" >&2; exit 1; }
	if ! multipass exec "aether-w$n" -- ip -o -4 addr | grep -q "inet $prefix.1$n/" && ping -c1 -W1 "$prefix.1$n" >/dev/null; then
		echo "$prefix.1$n is already used by another machine" >&2
		exit 1
	fi
done

[ -d "$lab/pki" ] || deploy/control/lab-certs.sh "$lab/pki" "$prefix.1" >"$lab/pki.log" 2>&1 || { cat "$lab/pki.log" >&2; exit 1; }
rm -f "$lab/pki.log"
render() { sed "s/10\.50\.0\./$prefix./g" "$1"; }
render deploy/control/voters.example.json >"$stage/common/voters.json"
render deploy/control/voter.nft >"$stage/common/voter.nft"
[ -e "$lab/cluster.json" ] || render deploy/control/cluster.example.json >"$lab/cluster.json"

echo "installing"
for n in 1 2 3; do
	(
		vm=aether-w$n
		cp -r "$stage/common" "$stage/worker$n"
		cp "$lab/pki/w$n.pem" "$stage/worker$n/worker.pem"
		cp "$lab/pki/w$n.key" "$stage/worker$n/worker.key"
		cp "$lab/pki/ca.pem" "$stage/worker$n/"
		(cd "$stage/worker$n" && sha256sum -- * >../sums$n && mv ../sums$n SHA256SUMS)
		multipass exec "$vm" -- rm -rf "worker$n"
		multipass transfer -r "$stage/worker$n" "$vm":/home/ubuntu/
		multipass exec "$vm" -- sudo bash "worker$n/setup-worker.sh" "$n" "$prefix"
		multipass exec "$vm" -- rm -rf "worker$n" # it holds the key
	) >"$stage/setup$n.log" 2>&1 &
	pids[n]=$!
done
for n in 1 2 3; do
	wait "${pids[n]}" || { echo "aether-w$n:" >&2; cat "$stage/setup$n.log" >&2; exit 1; }
	echo "aether-w$n is ready at $prefix.1$n"
done
cat <<EOF

Start the controller (add -init-cluster the first time only):
  go run ./cmd/control -listen $prefix.1:8443 -spec $lab/cluster.json \\
    -cert $lab/pki/server.pem -key $lab/pki/server.key -client-ca $lab/pki/ca.pem
Stop the VMs when finished:
  multipass stop aether-w1 aether-w2 aether-w3
EOF
