#!/usr/bin/env bash
# Deploys the PostgreSQL and MinIO stack the Python exporter's test suite in tests/ expects,
# using the same template Konflux's integration test deploys
# (tests/templates/openshift-template.yaml). Every object in that template is a core
# Kubernetes object (Secret, ConfigMap, Service, Deployment, Job), so this works on kind,
# k3d or a real cluster; `oc` is only used for client-side template rendering.
#
# Usage: scripts/test_env_local.sh [up|forward|down]
#
#   up       render the template into NAMESPACE and wait for the bucket to exist
#   forward  forward PostgreSQL 5432 and MinIO 9000 to localhost until interrupted
#   down     delete NAMESPACE
set -euo pipefail

cd "$(dirname "$0")/.."

NAMESPACE="${NAMESPACE:-floorist-test}"
ACTION="${1:-up}"

require() {
    command -v "$1" >/dev/null 2>&1 || {
        echo "ERROR: $1 not found in PATH" >&2
        exit 1
    }
}

up() {
    require kubectl
    require oc

    echo "=== Deploying the test stack into namespace ${NAMESPACE} ==="
    kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    oc process --local -f ./tests/templates/openshift-template.yaml -o yaml |
        kubectl apply -n "${NAMESPACE}" -f -

    kubectl -n "${NAMESPACE}" rollout status deployment/postgresql --timeout=300s
    kubectl -n "${NAMESPACE}" rollout status deployment/minio --timeout=300s
    # The bucket has to exist before the suite runs: it asserts the bucket is empty.
    kubectl -n "${NAMESPACE}" wait --for=condition=complete job/minio-createbucket \
        --timeout=300s

    echo ""
    echo "Stack is up. Start the port forwards with:"
    echo "  scripts/test_env_local.sh forward"
    echo "Credentials and ports match tests/env.yaml.example (docker-compose is gone)."
}

forward() {
    require kubectl

    kubectl -n "${NAMESPACE}" port-forward svc/db 5432:5432 &
    local db_pid=$!
    kubectl -n "${NAMESPACE}" port-forward svc/minio 9000:9000 &
    local minio_pid=$!
    # shellcheck disable=SC2064 # expand the pids now: they are not in scope in the trap
    trap "kill ${db_pid} ${minio_pid} 2>/dev/null || true" EXIT INT TERM

    echo "PostgreSQL on 127.0.0.1:5432, MinIO on 127.0.0.1:9000. Ctrl-C to stop."
    wait
}

down() {
    require kubectl
    kubectl delete namespace "${NAMESPACE}" --ignore-not-found
}

case "${ACTION}" in
    up) up ;;
    forward) forward ;;
    down) down ;;
    *)
        echo "Usage: $0 [up|forward|down]" >&2
        exit 2
        ;;
esac
