#!/usr/bin/env bash
set -euo pipefail
go=${GO:-go}
ldflags=$1
shift
if [[ $GOARCH == amd64 ]]; then
    export GOAMD64=v1 GOEXPERIMENT=''
    module=github.com/kuasar-sandbox/gvisor
    identity=$("$go" run -mod=readonly "$module/cmd/kuasar-build-id")
    [[ $identity =~ ^kuasar-v1-[0-9a-f]{64}$ ]] || { echo 'invalid Sentry identity' >&2; exit 1; }
    ldflags+=" -s -w -X $module/runsc/version.version=$identity"
fi
"$go" build -mod=readonly -ldflags "$ldflags" "$@" ./cmd/sandbox-ctl
