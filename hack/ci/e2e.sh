#!/usr/bin/env bash
# Prow E2E entrypoint - runs Kind E2E tests
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}"
if [ -f "${ROOT}/scripts/ci/e2e.sh" ]; then
  exec "${ROOT}/scripts/ci/e2e.sh" "$@"
else
  exec make test-e2e
fi
