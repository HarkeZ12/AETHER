#!/usr/bin/env bash
# Build and install an image on a worker VM. Run as root inside the VM.
# Usage: build-image.sh <alias> <image.json> <published app directory>
#
# The base is a small Ubuntu of the VM's own release, with the libraries a
# self-contained .NET application needs. The application is copied to /app.
set -euo pipefail

if [ $# -ne 3 ]; then
	sed -n '2,3s/^# //p' "$0" >&2
	exit 2
fi
alias=$1 manifest=$2 app=$3
images=${AETHER_ROOT:-/var/lib/aether}/images
aether=${AETHER_BIN:-aether}

[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
systemd-detect-virt --quiet --vm || { echo "run inside a worker VM" >&2; exit 1; }
[[ $alias =~ ^[a-z0-9][a-z0-9._-]{0,62}$ ]] || { echo "invalid alias" >&2; exit 1; }
# A service revision fixes its image, so an installed alias never changes.
[ ! -e "$images/$alias" ] || { echo "$alias already exists: use a new alias" >&2; exit 1; }

. /etc/os-release
mkdir -p "$images"
# The leading dot keeps an unfinished build from being a valid alias.
staging=$(mktemp -d "$images/.staging-XXXXXX")
trap 'rm -rf "$staging"' EXIT

# Check the manifest before the slow part.
mkdir "$staging/rootfs"
install -m 644 "$manifest" "$staging/image.json"
"$aether" image check "$staging"

if ! command -v mmdebstrap >/dev/null; then
	apt-get update -q
	DEBIAN_FRONTEND=noninteractive apt-get install -q -y --no-install-recommends mmdebstrap
fi

mmdebstrap --quiet --variant=essential \
	--include=ca-certificates,tzdata,libssl3t64,libstdc++6,'?name(^libicu[0-9]+$)' \
	--dpkgopt='path-exclude=/usr/share/doc/*' --dpkgopt='path-exclude=/usr/share/man/*' \
	"$VERSION_CODENAME" "$staging/rootfs"
mkdir -p "$staging/rootfs/app"
cp -rL "$app/." "$staging/rootfs/app/"
chown -R root:root "$staging/rootfs/app"
chmod -R u=rwX,go=rX "$staging/rootfs/app"
command=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["command"])' "$manifest")
[ -x "$staging/rootfs$command" ] || { echo "$command is missing or not executable in the image" >&2; exit 1; }

chmod 755 "$staging"
mv "$staging" "$images/$alias"
trap - EXIT
echo "installed $alias ($(du -sh "$images/$alias" | cut -f1))"
