#!/usr/bin/env bash
# Source checks are a separate required CI stage, never artifact E2E.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
make test-e2e-scripts
CGO_ENABLED=0 ./scripts/with-cli-workspace.sh go test -vet=off -skip='^TestRace' -count=1 ./... ./cmd/sandbox-ctl/...
bash scripts/test-vhost-tmpfs-runner.sh
./scripts/test-vhost-tmpfs-enospc.sh
python3 -B "${KUASAR_RACE_CASE_RUNNER:-../kuasar-sandbox/ci/integration/race_cases.py}"
CGO_ENABLED=0 ./scripts/with-cli-workspace.sh go vet ./... ./cmd/sandbox-ctl/...
