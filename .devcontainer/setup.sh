#!/usr/bin/env bash
# Prepares a dev container for the FloorPlan operator: a kind cluster to deploy into and the
# envtest control plane for `make test`. Every step fails loudly: this script used to end
# with `|| true`, so it printed "ready" on a half-built container.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "Waiting for Docker..."
for _ in $(seq 1 30); do
  docker info >/dev/null 2>&1 && break
  sleep 2
done
docker info >/dev/null 2>&1 || {
  echo "ERROR: the Docker daemon is not reachable. Start it and re-run .devcontainer/setup.sh" >&2
  exit 1
}

echo "Creating kind cluster ${KIND_CLUSTER:-floorist-e2e} (if missing)..."
kind get clusters | grep -qx "${KIND_CLUSTER:-floorist-e2e}" ||
  kind create cluster --name "${KIND_CLUSTER:-floorist-e2e}" --wait 120s
kubectl get nodes

echo "Installing the envtest control plane and the local tool binaries..."
make envtest
make kustomize controller-gen

go version
kubectl version --client
kind version
k9s version --short || true

cat <<'EOF'
Dev container ready: kind cluster + envtest.
  make test                    unit and envtest integration tests
  make lint                    golangci-lint at the pinned version
  make deploy IMG=floorist:dev deploy the manager into the kind cluster
  make docker-build IMG=floorist:dev && make test-e2e
                               build the image and run the e2e suite
EOF
