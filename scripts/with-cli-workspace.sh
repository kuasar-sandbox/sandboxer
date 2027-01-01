#!/usr/bin/env bash
# Keep the SDK and its internal CLI on the same source revision. Platform
# builds already supply the exact module closure, including Preview bindings.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
go=${GO:-go}
case "$("$go" env GOWORK)" in
    ''|off)
        work=$(mktemp -d)
        trap 'rm -rf "$work"' EXIT
        GOWORK=off "$go" -C "$work" work init "$PWD" "$PWD/cmd/sandbox-ctl"
        export GOWORK="$work/go.work"
        ;;
esac
"$@"
