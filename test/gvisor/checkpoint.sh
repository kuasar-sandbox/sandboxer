#!/usr/bin/env bash
# Opt-in Linux/amd64 test. No KVM, image extraction, host mount or mkfs.
#
#   BIN=/absolute/bin SANDBOX_GVISOR_PATH=/absolute/runsc \
#     bash test/gvisor/checkpoint.sh LOWER.raw UPPER.raw
#
# BIN contains sandbox-ctl, vmlinux (E identity only) and the matching
# sandbox-runtime.bundle. Supply a flat, uncompressed EROFS block image
# containing static /bin/busybox and a compatible writable ext4 template
# with upperdir. Both are read-only inputs. The runtime needs its normal
# cgroup v2, FUSE and userfaultfd permissions. Set SYSTEMD=runtime to use
# a root fixture prepared for systemd, or PREPARE_ONLY=1 to just pack E.
set -euo pipefail
umask 077
[[ $(uname -sm) == "Linux x86_64" ]] || { echo "requires Linux amd64" >&2; exit 2; }
[[ $# == 2 ]] || { echo "usage: $0 LOWER.raw UPPER.raw" >&2; exit 2; }
: "${BIN:?directory with sandbox-ctl, vmlinux and sandbox-runtime.bundle}"
BIN=$(realpath "$BIN")
LOWER=$(realpath "$1")
UPPER=$(realpath "$2")
SYSTEMD=${SYSTEMD:-off}
case "$SYSTEMD" in off|auto|runtime|provided) ;; *) echo "bad SYSTEMD" >&2; exit 2;; esac
if [[ ${PREPARE_ONLY:-0} != 1 ]]; then
    : "${SANDBOX_GVISOR_PATH:?path to the matching Kuasar runsc}"
    export SANDBOX_GVISOR_PATH
    SANDBOX_GVISOR_PATH=$(realpath "$SANDBOX_GVISOR_PATH")
    [[ -x $SANDBOX_GVISOR_PATH && -x $BIN/sandbox-ctl ]]
fi
unset MANIFEST_KEY MANIFEST_CONFIG SANDBOX_CONFIG SANDBOX_RUN_ROOT SANDBOX_BASE_ROOT

cd "$(dirname "$0")/../.."
# Keep runsc's nested control socket below the Linux sun_path limit.
WORK=$(mktemp -d /tmp/gv.XXXXXXXX)
echo "gvisor test directory: $WORK"
mkdir "$WORK/base" "$WORK/run"
CTL="$BIN/sandbox-ctl"
RUN_PID=""
SID="gv-$BASHPID"
TARGET=(--sandbox-id "$SID" --path-id gv --run-root "$WORK/run")
START=("${TARGET[@]}" --base-root "$WORK/base" --enable-checkpoint --config "$WORK/host.yaml" --tty=false)
cleanup() {
    local status=$?
    set +e
    if [[ -n $RUN_PID ]]; then
        kill -TERM "$RUN_PID" 2>/dev/null
        wait "$RUN_PID" 2>/dev/null
    fi
    if ((status != 0)); then
        for log in "$WORK"/*.log; do
            [[ -s $log ]] && tail -n 60 "$log" >&2
        done
        echo "kept failure logs in $WORK" >&2
    elif [[ ${KEEP_WORK:-0} != 1 && ${PREPARE_ONLY:-0} != 1 ]]; then
        rm -rf -- "$WORK"
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

CGO_ENABLED=0 go build -trimpath -o "$WORK/fixture" ./test/fixtures/gvisorexec
CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o "$WORK/probe" ./test/fixtures/gvisorexec/guest
E=$("$WORK/fixture" pack "$WORK/inputs" "$LOWER" "$UPPER" \
    "$BIN/vmlinux" "$BIN/sandbox-runtime.bundle" "$SYSTEMD")
python3 - "$BIN" >"$WORK/host.yaml" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
print(json.dumps({
    "resources": {"capacity": {"cpu": 1, "memory": "512MiB"},
                  "allocatable": {"cpu": 1, "memory": "256MiB"}},
    "boot": {"kernel": (root / "vmlinux").as_uri(),
             "runtime": (root / "sandbox-runtime.bundle").as_uri()},
    "network": {}
}))
PY
if [[ ${PREPARE_ONLY:-0} == 1 ]]; then
    echo "prepared $E"
    exit 0
fi

guest() {
    timeout -k 3 15 "$CTL" exec "${TARGET[@]}" --tty=false -- /bin/busybox "$@"
}
start() {
    local generation=$1
    shift
    timeout -k 10 240 "$CTL" run "${START[@]}" --run-id "test-$generation" "$@" \
        >"$WORK/run-$generation.log" 2>&1 &
    RUN_PID=$!
    local deadline=$((SECONDS + 60))
    while ((SECONDS < deadline)); do
        if ! kill -0 "$RUN_PID" 2>/dev/null; then
            echo "generation $generation exited before exec" >&2
            return 1
        fi
        if guest test -s /work/epochs 2>"$WORK/exec.log"; then return; fi
        sleep .5
    done
    echo "generation $generation did not become executable" >&2
    return 1
}
install_probe() {
    # Only the in-sandbox process writes files inside the guest.
    timeout -k 3 45 "$CTL" exec "${TARGET[@]}" --tty=false --stdin-from "$WORK/probe" -- \
        /bin/busybox sh -ec '
            cd /run/lifecycle-probe
            /bin/busybox cat >pending
            /bin/busybox chmod 755 pending
            /bin/busybox mv pending probe'
}
verify() {
    local generation=$1 deadline=$((SECONDS + 10))
    while ((SECONDS < deadline)); do
        if guest sh -ec '
            test -s /run/lifecycle-probe/plugin.ready
            test "$(/bin/busybox wc -l </work/epochs)" -ge "$1"
        ' check "$((generation+1))" 2>"$WORK/pending.log"; then break; fi
        sleep .5
    done
    guest test -s /run/lifecycle-probe/plugin.ready
    guest cat /work/epochs >"$WORK/epochs-$generation"
    guest cat /run/lifecycle-probe/plugin.events >"$WORK/events-$generation"
    guest cat /work/shared-state >"$WORK/shared-$generation"
    guest test ! -e /work/unlinked-state
    python3 -I - "$WORK" "$generation" <<'PY'
from pathlib import Path
import re, sys
root, generation = Path(sys.argv[1]), int(sys.argv[2])
initial = (root / "epochs-0").read_text().splitlines()
assert len(initial) == 1 and re.fullmatch(r"cold [1-9][0-9]* [0-9a-f]{32}", initial[0]), initial
epochs = (root / f"epochs-{generation}").read_text().splitlines()
expected = initial + [initial[0].replace("cold ", "restore ")] * generation
assert epochs == expected, (epochs, expected)
events = (root / f"events-{generation}").read_text().splitlines()
assert len(events) == 2 * generation, events
for begin, end in zip(events[::2], events[1::2]):
    kind, token = begin.split()
    assert kind == "quiesce" and end == f"restore {token}", events
if generation:
    prior = (root / f"events-{generation-1}").read_text().splitlines()
    assert events[:-2] == prior
token = events[-1].split()[1] if generation else "cold"
shared = (root / f"shared-{generation}").read_bytes()
pattern = f"shared {token}\n".encode()
size = 3 * 4096
assert shared == (pattern * (size // len(pattern) + 1))[:size], (generation, len(shared))
PY
    if ((generation)); then
        [[ $(guest cat /work/disk-generation) == "$generation" ]]
    fi
}
capture() {
    local id=$1
    guest sh -ec 'echo "$1" >/work/disk-generation' prepare "$id"
    timeout -k 5 120 "$CTL" checkpoint create --snapshot=true --checkpoint "g$id" \
        --path-id gv --run-root "$WORK/run" --json >"$WORK/checkpoint-$id.json" 2>"$WORK/capture-$id.log"
    wait "$RUN_PID"
    RUN_PID=""
    SNAPSHOT=$("$WORK/fixture" check "$WORK/base/gv/checkpoint" "g$id" "$WORK/checkpoint-$id.json")
}
reject_wrong_executor() {
    local rc=0
    timeout -k 3 20 "$CTL" run "${START[@]}" --restore "$SNAPSHOT" --executor kvm \
        >"$WORK/mismatch.log" 2>&1 || rc=$?
    [[ $rc -gt 0 && $rc -lt 124 ]]
    grep -Fq 'executor mismatch: requested=kvm snapshot=gvisor' "$WORK/mismatch.log"
}

start 0 --from "$E" --executor gvisor
install_probe
verify 0
capture 1
reject_wrong_executor
start 1 --restore "$SNAPSHOT"
verify 1
capture 2
start 2 --restore "$SNAPSHOT" --executor auto
verify 2
guest touch /run/lifecycle-probe/stop
wait "$RUN_PID"
RUN_PID=""
echo "PASS gVisor anonymous memory, MAP_SHARED, unlinked fd across two generations, lifecycle hooks, restore signals and executor selection"
