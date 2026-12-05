#!/usr/bin/env bash
set -euo pipefail
echo "Waiting for Docker..."
for i in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 2; done
echo "Creating k3d floorist-dev (if missing)..."
if ! k3d cluster list | grep -q floorist-dev; then
  k3d cluster create floorist-dev --wait --timeout 120s --agents 0 --k3s-arg "--disable=traefik@server:0"
fi
kubectl get nodes
echo "Installing envtest/tools..."
make -C /workspaces/floorist setup-envtest 2>/dev/null || make setup-envtest || true
go version; kubectl version --client; k3d version; k9s version --short || true
echo "Codespace ready: k3d floorist-dev + envtest"
echo "  make test        (unit+envtest, see docs/spec/TEST_MATRIX.md)"
echo "  make run         (operator locally against k3d)"
echo "  hack/deploy.sh   (build+load+deploy)"
