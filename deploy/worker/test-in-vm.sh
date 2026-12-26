#!/usr/bin/env bash
# Build aether and its tests here, then run the root tests in a disposable VM.
# The checkout must be under your home directory: the multipass snap cannot read /tmp.
# Usage: deploy/worker/test-in-vm.sh [go test flags, e.g. -test.run=ExitCodes]
set -euo pipefail

VM=aether-runtime
cd "$(dirname "$0")/../.."

if ! multipass info "$VM" >/dev/null 2>&1; then
	multipass launch --name "$VM" --cpus 1 --memory 768M --disk 6G
fi
multipass start "$VM" >/dev/null

mkdir -p bin
CGO_ENABLED=0 go build -o bin/aether ./cmd/aether
CGO_ENABLED=0 go test -c -o bin/aether-vmtests ./cmd/aether

# multipass exec cut off binaries sent through stdin, so copy them as files
# and compare checksums before running anything.
multipass exec "$VM" -- rm -rf /home/ubuntu/aether-test
multipass exec "$VM" -- mkdir /home/ubuntu/aether-test
multipass transfer bin/aether bin/aether-vmtests "$VM":/home/ubuntu/aether-test/
(cd bin && sha256sum aether aether-vmtests) >bin/SHA256SUMS
multipass transfer bin/SHA256SUMS "$VM":/home/ubuntu/aether-test/
multipass exec "$VM" --working-directory /home/ubuntu/aether-test -- sha256sum --quiet -c SHA256SUMS
multipass exec "$VM" -- chmod +x aether-test/aether aether-test/aether-vmtests

multipass exec "$VM" -- sudo env AETHER_VM_BIN=/home/ubuntu/aether-test/aether \
	/home/ubuntu/aether-test/aether-vmtests -test.v -test.timeout=2m "$@"
echo "Stop the VM when finished: multipass stop $VM"
