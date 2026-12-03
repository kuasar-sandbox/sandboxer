#!/usr/bin/env bash
# Capture and publication have separate structured results and retry boundaries.
capture_publish_snapshot() { # sid run-root output manifest-config [capture args...]
    local sid=$1 run_root=$2 directory=$3 manifest_config=$4 source
    shift 4
    mkdir -p "$directory"
    "$BIN/sandbox-ctl" snapshot --sandbox-id "$sid" --run-root "$run_root" \
        --output "$directory" --json "$@" >"$directory/capture.json" || return
    source=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshotRef"])' "$directory/capture.json") || return
    "$BIN/sandbox-ctl" publish --manifest-config "$manifest_config" \
        --source-dir "$directory" --json "$source" >"$directory/publish.json" || return
    python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshotRef"])' "$directory/publish.json"
}
