#!/usr/bin/env bash
# Publish a self-contained linux-x64 bundle of apps/tickets for deploy/worker/build-image.sh.
# Usage: ./publish.sh [output_dir]
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
out_dir=${1:-"$script_dir/dist/tickets"}

rm -rf "$out_dir"
mkdir -p "$out_dir"

dotnet publish "$script_dir/src/Tickets/Tickets.csproj" \
  -c Release \
  -r linux-x64 \
  --self-contained true \
  -p:PublishSingleFile=false \
  -p:DebugType=None \
  -p:DebugSymbols=false \
  -o "$out_dir"

chmod +x "$out_dir/Tickets"

test -x "$out_dir/Tickets"
test -f "$out_dir/wwwroot/index.html"
test -f "$script_dir/image.json"

echo "Published self-contained Tickets bundle to $out_dir"
echo "Install in worker VM with:"
echo "  sudo deploy/worker/build-image.sh tickets-v1 apps/tickets/image.json $out_dir"
