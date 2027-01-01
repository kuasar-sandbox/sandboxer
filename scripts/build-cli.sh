#!/usr/bin/env bash
set -euo pipefail
go=${GO:-go}
ldflags=$1
shift
if [[ $GOARCH == amd64 ]]; then
    export GOAMD64=v1 GOEXPERIMENT=''
    module=github.com/kuasar-sandbox/gvisor
    # Build the generator for the host. Run it with the original target
    # environment so its go list computes the Linux/amd64 Sentry graph.
    host_os=$("$go" env GOHOSTOS)
    host_arch=$("$go" env GOHOSTARCH)
    tools=$(mktemp -d)
    trap 'rm -rf "$tools"' EXIT
    GOOS="$host_os" GOARCH="$host_arch" "$go" build -mod=readonly \
        -o "$tools/kuasar-build-id" "$module/cmd/kuasar-build-id"
    identity=$("$tools/kuasar-build-id")
    [[ $identity =~ ^kuasar-v1-[0-9a-f]{64}$ ]] || { echo 'invalid Sentry identity' >&2; exit 1; }
    # usage_perf.py needs the CLI's Go symbols and DWARF. Leave stripping
    # to the caller. The shared identity describes the separate Sentry.
    ldflags+=" -X $module/runsc/version.version=$identity"
fi
"$go" build -mod=readonly -ldflags "$ldflags" "$@" ./cmd/sandbox-ctl
