#!/usr/bin/env bash
# e2e-requires: ["docker","kvm","userfaultfd"]
# Retained ordinary/versioned cold/restore/bind and isolated single-disk capture.
set -euo pipefail
source "${E2E_LIB:?}/common.sh"
source "$E2E_LIB/sandboxer/tarstream.sh"
require_root
require_kvm
: "${WORK:?}" "${OUT:?}" "${E2E_IMAGE:?}"
mkdir -p "$WORK" "$OUT"
export MANIFEST_KEY=3333333333333333333333333333333333333333333333333333333333333333
cat >"$WORK/manifest.yaml" <<EOF
manifest: {key: "$MANIFEST_KEY"}
crypto: {chunk: aes, manifest: aes, local: off}
EOF
RUN_ROOT="$WORK/run"
BASE_ROOT="$WORK/base"
PID=""
cleanup() {
    local status=$?
    if [ -n "$PID" ]; then kill -TERM "$PID" 2>/dev/null || true; wait "$PID" || true; fi
    exit "$status"
}
trap cleanup EXIT
docker save "$E2E_IMAGE" | "$BIN/flatten-ctl" export --output "$WORK/root.img" --no-progress
ROOT=$(plaintext_tarstream_ref "$WORK/root.img")
truncate -s 128M "$WORK/root.ext4"
mkfs.ext4 -q -F -O ^has_journal "$WORK/root.ext4"
cat >"$WORK/cold.yaml" <<EOF
resources: {capacity: {cpu: 1, memory: 512MiB}, allocatable: {cpu: 1, memory: 512MiB}}
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
  root:
    base: $ROOT
    overlay: {diff_template: file://$WORK/root.ext4}
  disks:
    - {name: empty, slot: {size: 32MiB}}
    - {name: work, slot: {size: 32MiB}}
    - {name: rebound, slot: {size: 32MiB}}
mounts:
  - {type: disk, source: empty, target: /empty}
  - {type: disk, source: work, target: /work}
  - {type: disk, source: rebound, target: /rebound}
launch: {exec: /bin/sleep, args: ["3600"], restart: never}
EOF
cat >"$WORK/host.yaml" <<EOF
resources: {capacity: {cpu: 1, memory: 512MiB}, allocatable: {cpu: 1, memory: 512MiB}}
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
EOF
cat >"$WORK/read.yaml" <<EOF
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
  root: {overlay: {diff_template: file://$WORK/root.ext4}}
launch: {exec: /bin/sleep, args: ["3600"], restart: never}
EOF
printf '%s\n' '{"kind":"disk","version":1,"size":33554432}' >"$WORK/new.disk.json"
resolve_capture() {
    python3 - "$1" "$2" "$3" <<'PY'
import json, os, sys
ref=json.load(open(sys.argv[1]))[sys.argv[2]]
assert ref.startswith("file://") and "/" not in ref.removeprefix("file://"),ref
print("file://"+os.path.join(sys.argv[3],ref.removeprefix("file://")))
PY
}
start() {
    PATH_ID=$1 RUN_ID=$2
    shift 2
    "$BIN/sandbox-ctl" run --sandbox-id "$SID" --path-id "$PATH_ID" \
        --retain-instance "$SID-instance" --run-id "$RUN_ID" --manifest-config "$WORK/manifest.yaml" \
        --run-root "$RUN_ROOT" --base-root "$BASE_ROOT" --ch-binary "$BIN/cloud-hypervisor" \
        "${BACKEND[@]}" "$@" >"$OUT/$PATH_ID.log" 2>&1 &
    PID=$!
    for _ in $(seq 1 160); do
        if "$BIN/sandbox-ctl" exec --path-id "$PATH_ID" --run-root "$RUN_ROOT" -- /bin/true >/dev/null 2>&1; then return; fi
        kill -0 "$PID" || { cat "$OUT/$PATH_ID.log"; e2e_fail "runtime exited"; }
        sleep .1
    done
    e2e_fail "runtime not ready"
}
guest() { "$BIN/sandbox-ctl" exec --path-id "$PATH_ID" --run-root "$RUN_ROOT" -- "$@"; }
stop() { kill -TERM "$PID"; wait "$PID" || true; PID=""; }
for backend in ordinary versioned; do
    SID="ended-$backend"
    BACKEND=()
    [ "$backend" != versioned ] || BACKEND=(--enable-checkpoint)
    start "$backend-source" "$backend-run" --config "$WORK/cold.yaml"
    "$BIN/sandbox-ctl" disk bind --path-id "$PATH_ID" --run-root "$RUN_ROOT" --disk work --disk-spec "$WORK/new.disk.json"
    guest /bin/sh -c 'echo before > /work/value; sync'
    state="$BASE_ROOT/$PATH_ID/checkpoint"
    if "$BIN/sandbox-ctl" export --state-dir "$state" --run-id "$RUN_ID" --output "$WORK/busy" >"$OUT/busy.log" 2>&1; then e2e_fail "active owner exported"; fi
    [ ! -e "$WORK/busy" ] || e2e_fail "busy owner created output"
    for mode in local bundle; do
        directory="$WORK/$backend-live-$mode"
        "$BIN/sandbox-ctl" export --path-id "$PATH_ID" --run-root "$RUN_ROOT" --disk work \
            --resume=true --mode "$mode" --output "$directory" --json >"$OUT/$backend-$mode.disk.json"
        python3 - "$OUT/$backend-$mode.disk.json" <<'PY'
import json,sys
d=json.load(open(sys.argv[1])); assert d["size"]==33554432
for ref in [d["base"],*d.get("base_from_refs",[])]:
    assert not ref.startswith("file://") or "/" not in ref.removeprefix("file://"),ref
PY
    done
    # Keep the original empty slot unbound across capture/restore. Bind a separate
    # slot from an existing Bundle and capture with the opposite mode. The
    # new upper is local; its unchanged parent keeps the selected Manifest.
    python3 - "$OUT/$backend-bundle.disk.json" "$WORK/$backend-live-bundle" "$WORK/$backend-bound.disk.json" <<'PY'
import json,os,sys
d=json.load(open(sys.argv[1]))
def absolute(ref):
    return 'file://'+os.path.join(sys.argv[2],ref.removeprefix('file://')) if ref.startswith('file://') else ref
d['base']=absolute(d['base'])
d['base_from_refs']=[absolute(r) for r in d.get('base_from_refs',[])]
json.dump(d,open(sys.argv[3],'w'))
PY
    "$BIN/sandbox-ctl" disk bind --path-id "$PATH_ID" --run-root "$RUN_ROOT" --disk rebound --disk-spec "$WORK/$backend-bound.disk.json"
    guest /bin/sh -c 'test "$(cat /rebound/value)" = before; echo rebound > /rebound/new; sync'
    "$BIN/sandbox-ctl" export --path-id "$PATH_ID" --run-root "$RUN_ROOT" --disk rebound \
        --resume=true --mode local --output "$WORK/$backend-mixed-disk" --json >"$OUT/$backend-mixed.disk.json"
    python3 - "$OUT/$backend-bundle.disk.json" "$OUT/$backend-mixed.disk.json" "$WORK/$backend-mixed-disk" <<'PY'
import json,os,sys
parent=json.load(open(sys.argv[1]))['base']
d=json.load(open(sys.argv[2]))
refs=[d['base'],*d.get('base_from_refs',[])]
assert len(refs)==2,refs
assert '@manifest:' not in refs[0],refs
assert refs[1].split('@manifest:',1)[1]==parent.split('@manifest:',1)[1],refs
for i,ref in enumerate(refs):
    name=ref.removeprefix('file://').split('@')[0]
    assert '/' not in name,name
    assert (open(os.path.join(sys.argv[3],name), "rb").read(4) == b"PK" + bytes([3,4])) == (i==1),ref
PY
    if [ "$backend" = versioned ]; then
        "$BIN/sandbox-ctl" checkpoint create --path-id "$PATH_ID" --run-root "$RUN_ROOT" \
            --checkpoint chosen --disk work --resume=true --json >"$OUT/$backend-checkpoint.json"
        if "$BIN/sandbox-ctl" checkpoint create --path-id "$PATH_ID" --run-root "$RUN_ROOT" \
            --checkpoint chosen --resume=true >"$OUT/duplicate.log" 2>&1; then e2e_fail "duplicate all-disk ID accepted"; fi
    fi
    snapshot_dir="$WORK/$backend-snapshot"
    "$BIN/sandbox-ctl" snapshot --path-id "$PATH_ID" --run-root "$RUN_ROOT" --resume=true \
        --output "$snapshot_dir" --mode bundle --json >"$OUT/$backend-snapshot.json"
    guest /bin/sh -c 'echo ended > /work/value; sync'
    stop
    if "$BIN/sandbox-ctl" export --state-dir "$state" --run-id wrong --output "$WORK/wrong" >/dev/null 2>&1; then e2e_fail "wrong run exported"; fi
    [ ! -e "$WORK/wrong" ] || e2e_fail "wrong run created output"
    (cd "$state" && find . -type f -print0 | sort -z | xargs -0 sha256sum) >"$OUT/$backend-before.sha"
    ended="$WORK/$backend-ended"
    "$BIN/sandbox-ctl" export --state-dir "$state" --run-id "$backend-run" --output "$ended" --mode bundle --manifest-config "$WORK/manifest.yaml" --json >"$OUT/$backend-ended.json"
    (cd "$state" && sha256sum -c "$OUT/$backend-before.sha") >"$OUT/$backend-source-unchanged.log"
    E=$(resolve_capture "$OUT/$backend-ended.json" sandboxRef "$ended")
    "$BIN/sandbox-ctl" info --manifest-config "$WORK/manifest.yaml" --json "$E" >"$OUT/$backend-ended-info.json"
    python3 - "$OUT/$backend-ended-info.json" "$ended" <<'PY'
import json,os,sys
ref=json.load(open(sys.argv[1]))['Boot']['Root']['Base']
assert ref.startswith('file://') and '@manifest:' not in ref,ref
name=ref.removeprefix('file://').split('@')[0]
assert '/' not in name,name
assert open(os.path.join(sys.argv[2],name), "rb").read(4) != b"PK" + bytes([3,4]),ref
PY
    start "$backend-ended-read" "$backend-ended-read-run" --config "$WORK/read.yaml" --from "$E"
    guest /bin/sh -c 'test "$(cat /work/value)" = ended'
    published="$WORK/$backend-published-disk"
    "$BIN/sandbox-ctl" publish --manifest-config "$WORK/manifest.yaml" --output "$published" \
        --json "$WORK/$backend-live-local/"*.disk.json >"$OUT/$backend-published.json"
    python3 - "$OUT/$backend-published.json" "$published/selection.disk.json" <<'PY_DISK'
import json, pathlib, sys
disk = json.loads(pathlib.Path(sys.argv[1]).read_text())["disk"]
assert disk["base"].startswith("file://") and "/" not in disk["base"][7:], disk
pathlib.Path(sys.argv[2]).write_text(json.dumps(disk))
PY_DISK
    (cd "$OUT" && "$BIN/sandbox-ctl" disk bind --path-id "$PATH_ID" --run-root "$RUN_ROOT" \
        --disk empty --disk-spec "$published/selection.disk.json")
    guest /bin/sh -c 'test "$(cat /empty/value)" = before'
    stop
    S=$(resolve_capture "$OUT/$backend-snapshot.json" snapshotRef "$snapshot_dir")
    start "$backend-restored" "$backend-restored-run" --config "$WORK/host.yaml" --restore "$S"
    guest /bin/sh -c 'test "$(cat /work/value)" = before; echo restored > /work/value; sync'
    restored_state="$BASE_ROOT/$PATH_ID/checkpoint"
    stop
    restored_end="$WORK/$backend-restored-end"
    "$BIN/sandbox-ctl" export --state-dir "$restored_state" --run-id "$backend-restored-run" \
        --output "$restored_end" --manifest-config "$WORK/manifest.yaml" --json >"$OUT/$backend-restored-end.json"
    E=$(resolve_capture "$OUT/$backend-restored-end.json" sandboxRef "$restored_end")
    start "$backend-restored-read" "$backend-restored-read-run" --config "$WORK/read.yaml" --from "$E"
    guest /bin/sh -c 'test "$(cat /work/value)" = restored'
    stop
done
echo "PASS snapshot.ended-disk.sh"
