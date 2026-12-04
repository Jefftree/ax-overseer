#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTEXT="${AX_OVERSEER_E2E_CONTEXT:-ax-local}"
NAMESPACE="${AX_OVERSEER_E2E_NAMESPACE:-ax-overseer-proto}"
ATESPACE="${AX_OVERSEER_E2E_ATESPACE:-default}"
IMAGE_TAG="${AX_OVERSEER_E2E_IMAGE_TAG:-localhost:5001/ax-factory-runner:dev}"
CONTROLLER_LOG="${AX_OVERSEER_CONTROLLER_LOG:-/tmp/ax-sandbox-controller.log}"
SKIP_BUILD="${AX_OVERSEER_SKIP_BUILD:-false}"
USE_EXISTING_CONTROLLER="${AX_OVERSEER_USE_EXISTING_CONTROLLER:-false}"

cd "${ROOT_DIR}"

if [[ "${SKIP_BUILD}" != "true" ]]; then
  echo "==> Building binaries and pushing ${IMAGE_TAG}"
  make build
  make push-image IMAGE="${IMAGE_TAG}"
fi

DIGEST_IMAGE="${AX_OVERSEER_E2E_IMAGE:-}"
if [[ -z "${DIGEST_IMAGE}" ]]; then
  DIGEST_IMAGE="$(docker inspect --format '{{index .RepoDigests 0}}' "${IMAGE_TAG}")"
fi
if [[ "${DIGEST_IMAGE}" != *"@sha256:"* ]]; then
  echo "ERROR: could not resolve digest-pinned image for ${IMAGE_TAG} (got: ${DIGEST_IMAGE})" >&2
  exit 1
fi
echo "==> Using digest-pinned image: ${DIGEST_IMAGE}"

echo "==> Installing Sandbox CRD and namespace ${NAMESPACE} on context ${CONTEXT}"
kubectl --context "${CONTEXT}" apply -f "${ROOT_DIR}/deploy/sandbox-crd.yaml"
kubectl --context "${CONTEXT}" create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl --context "${CONTEXT}" apply -f -

CONTROLLER_PID=""
cleanup() {
  if [[ -n "${CONTROLLER_PID}" ]]; then
    echo "==> Stopping ax-sandbox-controller (pid ${CONTROLLER_PID})"
    kill "${CONTROLLER_PID}" 2>/dev/null || true
    wait "${CONTROLLER_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if [[ "${USE_EXISTING_CONTROLLER}" != "true" ]]; then
  echo "==> Starting ax-sandbox-controller (logging to ${CONTROLLER_LOG})"
  "${ROOT_DIR}/bin/ax-sandbox-controller" \
    --context "${CONTEXT}" \
    --namespace "${NAMESPACE}" \
    --atespace "${ATESPACE}" \
    --default-image "${DIGEST_IMAGE}" \
    >"${CONTROLLER_LOG}" 2>&1 &
  CONTROLLER_PID=$!

  for _ in $(seq 1 40); do
    if grep -q "Sandbox controller started" "${CONTROLLER_LOG}" 2>/dev/null; then
      break
    fi
    if ! kill -0 "${CONTROLLER_PID}" 2>/dev/null; then
      echo "ERROR: ax-sandbox-controller exited prematurely:" >&2
      cat "${CONTROLLER_LOG}" >&2
      exit 1
    fi
    sleep 0.25
  done
  if ! grep -q "Sandbox controller started" "${CONTROLLER_LOG}" 2>/dev/null; then
    echo "ERROR: timed out waiting for ax-sandbox-controller startup:" >&2
    cat "${CONTROLLER_LOG}" >&2
    exit 1
  fi
fi

echo "==> Running live E2E suite"
(
  cd "${ROOT_DIR}/test/e2e"
  # shellcheck disable=SC2086
  AX_OVERSEER_E2E=true \
  AX_OVERSEER_E2E_CONTEXT="${CONTEXT}" \
  AX_OVERSEER_E2E_NAMESPACE="${NAMESPACE}" \
  AX_OVERSEER_E2E_ATESPACE="${ATESPACE}" \
  AX_OVERSEER_E2E_IMAGE="${DIGEST_IMAGE}" \
  AX_OVERSEER_E2E_FACTORY_BIN="${ROOT_DIR}/bin/factory" \
  AX_OVERSEER_E2E_GATEWAY="${AX_OVERSEER_E2E_GATEWAY:-}" \
  AX_OVERSEER_E2E_GEMINI_MODEL="${AX_OVERSEER_E2E_GEMINI_MODEL:-}" \
  go test -v -count=1 -timeout 15m ${AX_OVERSEER_E2E_TEST_ARGS:-} ./...
)
