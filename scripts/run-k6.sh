#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost}"
VUS="${VUS:-30}"
DURATION="${DURATION:-30s}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if command -v k6 >/dev/null 2>&1; then
  exec k6 run \
    -e "BASE_URL=${BASE_URL}" \
    -e "VUS=${VUS}" \
    -e "DURATION=${DURATION}" \
    ${CODE:+-e "CODE=${CODE}"} \
    "${REPO_ROOT}/loadtest/k6-redirects.js"
fi

# On macOS/Windows Docker Desktop, localhost inside a container points to the container itself.
DOCKER_BASE_URL="${BASE_URL}"
if [[ "${DOCKER_BASE_URL}" == http://localhost* || "${DOCKER_BASE_URL}" == http://127.0.0.1* ]]; then
  DOCKER_BASE_URL="${DOCKER_BASE_URL/localhost/host.docker.internal}"
  DOCKER_BASE_URL="${DOCKER_BASE_URL/127.0.0.1/host.docker.internal}"
fi

exec docker run --rm -i \
  -e "BASE_URL=${DOCKER_BASE_URL}" \
  -e "VUS=${VUS}" \
  -e "DURATION=${DURATION}" \
  ${CODE:+-e "CODE=${CODE}"} \
  grafana/k6 run - < "${REPO_ROOT}/loadtest/k6-redirects.js"
