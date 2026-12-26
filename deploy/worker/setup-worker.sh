#!/usr/bin/env bash
# Install the agent and one voter on a worker VM. provision.sh copies this
# directory's files into the VM and runs it there as root. It can run again to
# update a worker.
# Usage: setup-worker.sh <worker number> <network prefix, e.g. 10.97.0>
set -euo pipefail
n=$1 prefix=$2 address=$2.1$1 manager=$2.1
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
systemd-detect-virt --quiet --vm || { echo "run inside a worker VM" >&2; exit 1; }
cd "$(dirname "$0")"
sha256sum --quiet -c SHA256SUMS

# The address from DHCP stays, because Multipass itself uses it. This one never
# changes, and the kernel prefers it as the source inside the lab network.
link=$(ip -o route get "$manager" | grep -oP ' dev \K\S+')
cat >/etc/netplan/60-aether.yaml <<EOF
network:
  version: 2
  ethernets:
    $link:
      addresses: [$address/24]
      routes: # DHCP adds one to its gateway, which would use the other address
        - {to: $manager/32, scope: link, from: $address}
EOF
chmod 600 /etc/netplan/60-aether.yaml
# Netplan's output must be readable for systemd-networkd, so no strict umask here.
netplan apply
/usr/lib/systemd/systemd-networkd-wait-online --interface="$link" --timeout=20
for _ in $(seq 50); do
	ip -o route get "$manager" 2>/dev/null | grep -q " src $address " && break
	sleep 0.1
done
ip -o route get "$manager" | grep -q " src $address " || { echo "$address is not in use" >&2; exit 1; }

# Background updates would disturb the measurements, and desktop services take
# memory that the applications need.
for unit in apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service \
	packagekit.service ModemManager.service udisks2.service networkd-dispatcher.service multipathd.socket multipathd.service; do
	systemctl mask --now --quiet "$unit" 2>/dev/null || true
	systemctl reset-failed "$unit" 2>/dev/null || true
done

mkdir -p /etc/aether /var/lib/aether/images # readable: the voter is not root
install -d -m 700 /etc/aether/secrets
install -m 600 worker.pem worker.key ca.pem /etc/aether/
install -m 644 voters.json voter.nft /etc/aether/
# With 768 MiB for the VM, this leaves room for the system, the agent and the voter.
cat >/etc/aether/agent.env <<EOF
AGENT_ARGS=--controller https://$manager:8443 --cert /etc/aether/worker.pem --key /etc/aether/worker.key --ca /etc/aether/ca.pem --database $manager:5432 --proxy $manager --cpu 1000 --memory 384
EOF
nft -c -f /etc/aether/voter.nft

# install replaces the file, so running supervisors keep their old one.
install -m 755 aether aether-voter /usr/local/bin/
install -m 644 aether-agent.service aether-voter@.service aether-voter-firewall.service /etc/systemd/system/
mkdir -p "/etc/systemd/system/aether-voter@.service.d"
cat >/etc/systemd/system/aether-voter@.service.d/firewall.conf <<EOF
[Unit]
Requires=aether-voter-firewall.service
After=aether-voter-firewall.service
EOF
chmod -R u=rwX,go=rX /etc/systemd/system/aether-voter@.service.d

if [ ! -e /var/lib/aether/images/echo-v1 ]; then
	image=$(mktemp -d /var/lib/aether/images/.staging-XXXXXX)
	mkdir "$image/rootfs"
	install -m 755 echo "$image/rootfs/echo"
	install -m 644 image.json "$image/"
	chmod 755 "$image" "$image/rootfs"
	aether image check "$image"
	mv "$image" /var/lib/aether/images/echo-v1
fi

systemctl daemon-reload
systemctl enable --quiet aether-voter-firewall "aether-voter@$n" aether-agent
systemctl restart "aether-voter@$n" aether-agent
