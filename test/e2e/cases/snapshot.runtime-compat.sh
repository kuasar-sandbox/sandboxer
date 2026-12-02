#!/usr/bin/env bash
# e2e-requires: ["docker","kvm","tun","userfaultfd"]
# Historical runtime names retain C0 and memory through restore, capture and restore.
set -euo pipefail

source "${E2E_LIB:?E2E_LIB is required}/common.sh"
SANDBOXER_LIB="$E2E_LIB/sandboxer"
source "$SANDBOXER_LIB/tarstream.sh"

: "${E2E_WORKSPACE:?E2E_WORKSPACE is required}"
: "${WORK:?WORK is required}"
: "${OUT:?OUT is required}"
: "${E2E_IMAGE:?E2E_IMAGE is required}"

# The prepared workspace discovers this case in test/e2e/cases. Its ordinary
# inputs exercise the entire lifecycle with current products and historical
# names. An optional separately sealed fixture adds an actual v0.1.9 producer.
LEGACY_FIXTURE="$E2E_WORKSPACE/fixtures/runtime-v0.1.9-capture"
if [ "$#" -eq 0 ]; then
    script="$(realpath "${BASH_SOURCE[0]}")"
    scenario=0
    for name in sandbox-runtime.erofs sandbox-runtime.bundle-26.11.0.B002 sandbox-runtime.bundle; do
        scenario=$((scenario + 1))
        WORK="$WORK/c$scenario" OUT="$OUT/$name" bash "$script" current "$name"
    done
    if [ -d "$LEGACY_FIXTURE" ]; then
        WORK="$WORK/legacy" OUT="$OUT/v0.1.9" bash "$script" v0.1.9 sandbox-runtime.erofs
    else
        echo 'NOT RUN: v0.1.9 producer fixture is absent; current-product roundtrips do not prove cross-version compatibility'
    fi
    exit 0
fi

PRODUCER="$BIN/sandbox-ctl"
CH_BINARY="$BIN/cloud-hypervisor"
SOURCE_KERNEL="$BIN/vmlinux"
SOURCE_RUNTIME="$BIN/sandbox-runtime.bundle"
RUNTIME_NAME="${2:?runtime basename is required}"
case "$1" in
    current) ;;
    v0.1.9)
        [ "$(cat "$LEGACY_FIXTURE/version")" = v0.1.9 ] || e2e_fail "legacy fixture must identify v0.1.9"
        (cd "$LEGACY_FIXTURE" && sha256sum --check --strict SHA256SUMS)
        PRODUCER="$LEGACY_FIXTURE/sandbox-ctl"
        CH_BINARY="$LEGACY_FIXTURE/cloud-hypervisor"
        SOURCE_KERNEL="$LEGACY_FIXTURE/vmlinux"
        SOURCE_RUNTIME="$LEGACY_FIXTURE/sandbox-runtime.erofs"
        ;;
    *) e2e_fail "unknown runtime compatibility scenario: $1" ;;
esac

require_root
require_kvm
for command in cp docker ip ln mkfs.ext4 python3 rm sha256sum timeout truncate; do
    require_command "$command"
done
for binary in sandbox-ctl flatten-ctl cloud-hypervisor; do
    require_binary "$binary"
done
for file in "$PRODUCER" "$CH_BINARY" "$SOURCE_KERNEL" "$SOURCE_RUNTIME" "$BIN/sandbox-runtime.bundle"; do
    [ -f "$file" ] || e2e_fail "missing prepared product: $file"
done
docker image inspect "$E2E_IMAGE" >/dev/null 2>&1 || e2e_fail "prepared E2E_IMAGE is not loaded: $E2E_IMAGE"

mkdir -p "$WORK" "$OUT" "$WORK/runtime" "$WORK/capture" "$WORK/deploy" "$WORK/snapshot1" "$WORK/snapshot2"
TAP_NAME="rn$((BASHPID % 1000000))"
TAP_CREATED=0
RUNPID=""
cleanup() {
    local status=$?
    set +e
    [ -n "$RUNPID" ] && kill -0 "$RUNPID" 2>/dev/null && kill -TERM "$RUNPID" 2>/dev/null
    [ -n "$RUNPID" ] && wait "$RUNPID" 2>/dev/null
    [ "$TAP_CREATED" = 1 ] && ip link del "$TAP_NAME" 2>/dev/null
    exit "$status"
}
trap cleanup EXIT

ip tuntap add dev "$TAP_NAME" mode tap
TAP_CREATED=1
ip addr add 169.254.1.0/31 dev "$TAP_NAME"
ip link set "$TAP_NAME" up

ROOT_IMAGE="$WORK/root.image"
docker save "$E2E_IMAGE" | "$BIN/flatten-ctl" export --output "$ROOT_IMAGE" --no-progress
ROOT_REF="$(plaintext_tarstream_ref "$ROOT_IMAGE")"
truncate -s 1G "$WORK/root.template"
mkfs.ext4 -q -F -O ^has_journal "$WORK/root.template"
CAPTURE_RUNTIME="$WORK/capture/$RUNTIME_NAME"
cp --reflink=auto --sparse=always "$SOURCE_RUNTIME" "$CAPTURE_RUNTIME"
# Both restored runs keep the producer's CH and in-memory Linux. Only the Host
# binary changes in the historical-producer scenario.
sha256sum "$PRODUCER" "$BIN/sandbox-ctl" "$CH_BINARY" "$SOURCE_RUNTIME" >"$OUT/products.sha256"

PYCODE='import os,time
nonce=os.urandom(16).hex()
print("BOOT", flush=True)
i=0
while True:
    print("TICK", i, "NONCE="+nonce, flush=True)
    i+=1
    time.sleep(0.25)'
PYCODE_JSON="$(printf '%s' "$PYCODE" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')"
cat >"$WORK/cold.yaml" <<YAML
resources:
  capacity: { cpu: 1, memory: 512MiB }
  allocatable: { cpu: 1, memory: 512MiB }
network: { tap: $TAP_NAME, interface: eth0, ip: 169.254.1.1/31, hostname: runtime-compat }
boot:
  kernel: file://$SOURCE_KERNEL
  runtime: file://$CAPTURE_RUNTIME
  cmdline: "console=hvc0 printk.time=1"
  root:
    base: $ROOT_REF
    overlay: { diff: file://$WORK/cold.diff, diff_template: file://$WORK/root.template }
launch:
  args: ["-c", $PYCODE_JSON]
  restart: never
YAML

wait_progress() {
    local log=$1 pid=$2 minimum=$3 nonce=$4
    for _ in $(seq 1 600); do
        if awk -v minimum="$minimum" -v nonce="$nonce" '
            /^TICK([[:space:]]|$)/ {
                if (NF != 3 || $2 !~ /^[0-9]+$/ || $3 !~ /^NONCE=[0-9a-f]+$/ ||
                    (nonce != "" && $3 != "NONCE=" nonce)) { invalid=1; exit }
                if ($2 >= minimum) progressed=1
            }
            END { exit invalid || !progressed }
        ' "$log" 2>/dev/null; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || e2e_fail "sandbox exited before expected memory-state progress"
        sleep 0.05
    done
    e2e_fail "memory-state identity or progress was not preserved"
}

# Read the final record after waiting for the source process and log drain.
# The random nonce exists only in process memory, so a cold restart cannot pass.
capture_state() {
    local record
    record="$(awk '/^TICK([[:space:]]|$)/ { last=$0 } END { print last }' "$1")"
    [[ "$record" =~ ^TICK\ ([0-9]+)\ NONCE=([0-9a-f]{32})$ ]] || e2e_fail "invalid final process record"
    CAPTURE_TICK="${BASH_REMATCH[1]}"
    CAPTURE_NONCE="${BASH_REMATCH[2]}"
}

snapshot_input() {
    python3 - "$1" "$2" <<'PY'
import json, os, sys
ref = json.load(open(sys.argv[1]))['snapshotRef']
assert ref.startswith('file://'), ref
print('file://' + os.path.join(sys.argv[2], ref[7:]))
PY
}

check_capture_runtime() {
    local report=$1 directory=$2 expected=$3
    python3 - "$report" "$expected" "$RUNTIME_NAME" <<'PY'
import json, re, sys
ref = json.load(open(sys.argv[1]))['snapshotRef']
if sys.argv[2] == 'annotated':
    assert re.search(r'@runtime:' + re.escape(sys.argv[3]) + r':digest:[0-9a-f]{64}$', ref), ref
else:
    assert '@runtime:' not in ref, ref
PY
    local sandbox_file
    sandbox_file="$(python3 - "$report" "$directory" <<'PY'
import json, os, sys
ref = json.load(open(sys.argv[1]))['sandboxRef']
assert ref.startswith('file://'), ref
print(os.path.join(sys.argv[2], ref[7:].split('@', 1)[0]))
PY
)"
    "$BIN/sandbox-ctl" info --json "$sandbox_file" >"$report.c0.json"
    python3 - "$report.c0.json" "$RUNTIME_NAME" <<'PY'
import json, re, sys
cfg = json.load(open(sys.argv[1]))
assert re.fullmatch(r'file://' + re.escape(sys.argv[2]) + r'@digest:[0-9a-f]{64}', cfg['Boot']['Runtime']), cfg
PY
}

SID="runtime-cold-$BASHPID"
LOG="$OUT/cold.log"
"$PRODUCER" run --config "$WORK/cold.yaml" --ch-binary "$CH_BINARY" \
    --run-root "$WORK/runtime" --sandbox-id "$SID" >"$LOG" 2>&1 &
RUNPID=$!
wait_progress "$LOG" "$RUNPID" 10 ""
"$PRODUCER" snapshot --sandbox-id "$SID" --output "$WORK/snapshot1" --run-root "$WORK/runtime" --json \
    >"$OUT/capture1.json" 2>"$OUT/capture1.log"
wait "$RUNPID" || true
RUNPID=""
capture_state "$LOG"
SOURCE_NONCE="$CAPTURE_NONCE"
MINIMUM=$((CAPTURE_TICK + 3))
expected=annotated
[ "$1" = v0.1.9 ] && expected=unannotated
check_capture_runtime "$OUT/capture1.json" "$WORK/snapshot1" "$expected"
RESTORE_REF="$(snapshot_input "$OUT/capture1.json" "$WORK/snapshot1")"

# Preserve the historical name beside the new default, including same-name
# symlink discovery. Remove the original path so it cannot conceal a bad binding.
cp --reflink=auto --sparse=always "$CAPTURE_RUNTIME" "$WORK/deploy/legacy-runtime"
ln -s legacy-runtime "$WORK/deploy/$RUNTIME_NAME"
# The default must have a genuinely different identity even in the current
# product scenario. Change only verified alignment padding and its real digest;
# the source EROFS and legacy runtime stay untouched. This file is never booted.
python3 "$SANDBOXER_LIB/runtime_variant.py" "$BIN/sandbox-runtime.bundle" "$WORK/deploy/current.bundle"
python3 - "$SOURCE_RUNTIME" "$WORK/deploy/current.bundle" <<'PY'
import sys, zipfile
names = []
for path in sys.argv[1:]:
    with zipfile.ZipFile(path) as source:
        names.append(source.namelist())
assert names[0] != names[1], "test requires a distinct primary runtime identity"
PY
rm -- "$CAPTURE_RUNTIME"

for round in 1 2; do
    cat >"$WORK/restore$round.yaml" <<YAML
resources:
  capacity: { cpu: 1, memory: 512MiB }
  allocatable: { cpu: 1, memory: 512MiB }
network: { tap: $TAP_NAME, interface: eth0, ip: 169.254.1.1/31, hostname: runtime-compat }
boot:
  runtime: file://$WORK/deploy/current.bundle
  root:
    overlay: { diff: file://$WORK/restore$round.diff }
YAML
    SID="runtime-restore$round-$BASHPID"
    LOG="$OUT/restore$round.log"
    "$BIN/sandbox-ctl" run --restore "$RESTORE_REF" --config "$WORK/restore$round.yaml" \
        --ch-binary "$CH_BINARY" --run-root "$WORK/runtime" --sandbox-id "$SID" >"$LOG" 2>&1 &
    RUNPID=$!
    wait_progress "$LOG" "$RUNPID" "$MINIMUM" "$SOURCE_NONCE"
    python3 - "$WORK/runtime/$SID/snap-state/config.json" "$WORK/deploy/$RUNTIME_NAME" <<'PY'
import json, sys
cfg = json.load(open(sys.argv[1]))
assert len(cfg['pmem']) == 1 and cfg['pmem'][0]['file'] == sys.argv[2], cfg.get('pmem')
PY
    timeout -k 2s 15 "$BIN/sandbox-ctl" exec --sandbox-id "$SID" --run-root "$WORK/runtime" -- \
        python3 -c 'print("RESTORE-EXEC-OK")' >"$OUT/exec$round.log" 2>&1
    grep -q '^RESTORE-EXEC-OK' "$OUT/exec$round.log" || e2e_fail "restored guest exec failed"
    if [ "$round" = 1 ]; then
        "$BIN/sandbox-ctl" snapshot --sandbox-id "$SID" --output "$WORK/snapshot2" --run-root "$WORK/runtime" --json \
            >"$OUT/capture2.json" 2>"$OUT/capture2.log"
        wait "$RUNPID" || true
        RUNPID=""
        capture_state "$LOG"
        [ "$CAPTURE_NONCE" = "$SOURCE_NONCE" ] || e2e_fail "second capture changed process identity"
        MINIMUM=$((CAPTURE_TICK + 3))
        check_capture_runtime "$OUT/capture2.json" "$WORK/snapshot2" annotated
        RESTORE_REF="$(snapshot_input "$OUT/capture2.json" "$WORK/snapshot2")"
    else
        kill -TERM "$RUNPID"
        wait "$RUNPID" || true
        RUNPID=""
    fi
done

echo "PASS snapshot.runtime-compat.sh producer=$1 runtime=$RUNTIME_NAME"
