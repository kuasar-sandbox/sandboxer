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
# Set GVISOR_TEST_NETWORK=1 to also exercise a replacement Ethernet TAP
# on each restore. Requires iproute2 and privileges for a private network namespace.
# GVISOR_TEST_DISKS=1 starts a cold mkfs root with eight mixed data
# disks, subpaths, transient mounts and two loopback forwards.
# GVISOR_TEST_RETAIN=1 exercises managed retirement and Reset.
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
NETNS=""
PEER=""
NETCMD=()
SID="gv-$BASHPID"
TARGET=(--sandbox-id "$SID" --path-id gv --run-root "$WORK/run")
START=("${TARGET[@]}" --base-root "$WORK/base" --enable-checkpoint --config "$WORK/host.yaml" --tty=false)
DISKS=${GVISOR_TEST_DISKS:-0}
RETAIN=${GVISOR_TEST_RETAIN:-0}
if ((RETAIN)); then START+=(--retain-instance test-instance); fi
if ((DISKS)); then
    START+=(--connect "$WORK/49983:127.0.0.1:49983" --connect "$WORK/49999:127.0.0.1:49999")
    # Count only forwarding helpers. Management and exec keep using --guest.
    # Record starts per generation so an unexpected reconnect is visible.
    export GVISOR_REAL_RUNSC="$SANDBOX_GVISOR_PATH"
    export SANDBOX_GVISOR_PATH="$WORK/trace-runsc"
    cat >"$SANDBOX_GVISOR_PATH" <<'SH'
#!/bin/bash
set -eu
for arg; do
    if [[ $arg == --forward ]]; then echo start >>"$GVISOR_FORWARD_LOG"; fi
done
exec "$GVISOR_REAL_RUNSC" "$@"
SH
    chmod 700 "$SANDBOX_GVISOR_PATH"
fi
cleanup() {
    local status=$?
    set +e
    if [[ -n $RUN_PID ]]; then
        kill -TERM "$RUN_PID" 2>/dev/null
        wait "$RUN_PID" 2>/dev/null
    fi
    if [[ -n $PEER ]]; then
        kill "$PEER" 2>/dev/null
        wait "$PEER" 2>/dev/null
    fi
    if [[ -n $NETNS ]]; then ip netns del "$NETNS" || status=1; fi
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
if ((DISKS)); then
    python3 -I - "$WORK/host.yaml" <<'PY'
import json, sys
from pathlib import Path
p = Path(sys.argv[1])
cfg = json.loads(p.read_text())
p.with_name("kvm.yaml").write_text(json.dumps(cfg))
cfg["network"]["hostname"] = "ks-disk-test"
cfg["resources"]["allocatable"]["cpu"] = 0.5
cfg["resources"]["overhead"] = {"memory": "48MiB"}
cfg["resources"]["watermark_high"] = {"ratio": 0.75}
cfg["resources"]["diff_cow"] = {"write_bandwidth_per_disk": "128MiB", "read_iops_per_disk": 10000}
p.write_text(json.dumps(cfg))
PY
fi
if [[ ${PREPARE_ONLY:-0} == 1 ]]; then
    echo "prepared $E"
    exit 0
fi

if [[ ${GVISOR_TEST_NETWORK:-0} == 1 ]]; then
    ip netns add "${WORK##*/}"
    NETNS=${WORK##*/}
    NETCMD=(nsenter --net="/run/netns/$NETNS")
    ip -n "$NETNS" link set lo up
    "${NETCMD[@]}" python3 -I -u - >"$WORK/peer.log" 2>&1 <<'PY' &
import socket
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    s.bind(("0.0.0.0", 18081))
    while True:
        msg, peer = s.recvfrom(256)
        assert peer[0] == "192.0.2.2"
        print(msg.decode())
        s.sendto(msg, peer)
PY
    PEER=$!
fi

replace_tap() {
    local n=$1
    if ((n)); then "${NETCMD[@]}" ip tuntap del dev "tap$((n-1))" mode tap; fi
    "${NETCMD[@]}" ip tuntap add dev "tap$n" mode tap
    ip -n "$NETNS" addr add 192.0.2.1/30 dev "tap$n"
    ip -n "$NETNS" link set "tap$n" mtu 1400 up
    python3 -I - "$WORK/host.yaml" "$n" <<'PY'
from pathlib import Path
import json, sys
path, n = Path(sys.argv[1]), sys.argv[2]
cfg = json.loads(path.read_text())
cfg["network"] = dict(tap="tap"+n, ip="192.0.2.2/30", nexthop="192.0.2.1",
                      mac="02:00:00:00:00:01", mtu=1400, hostname="ks-net-test")
path.write_text(json.dumps(cfg))
cfg["network"]["mtu"] = 1390
path.with_name("bad-mtu.yaml").write_text(json.dumps(cfg))
PY
    if ((n)); then
        local rc=0
        local retain=()
        if ((RETAIN)); then retain+=(--retain-instance test-instance); fi
        timeout -k 3 25 "${NETCMD[@]}" "$CTL" run "${TARGET[@]}" --base-root "$WORK/base" \
            --enable-checkpoint --config "$WORK/bad-mtu.yaml" --tty=false --restore "$SNAPSHOT" \
            "${retain[@]}" --run-id "bad-$n" >"$WORK/bad-$n.log" 2>&1 || rc=$?
        [[ $rc -gt 0 && $rc -lt 124 ]]
        grep -qi 'network identity mismatch' "$WORK/bad-$n.log"
    fi
}

guest() {
    timeout -k 3 15 "$CTL" exec "${TARGET[@]}" --tty=false -- /bin/busybox "$@"
}
start() {
    local generation=$1
    shift
    if [[ -n $NETNS ]]; then replace_tap "$generation"; fi
    export GVISOR_FORWARD_LOG="$WORK/forward-$generation"
    local args=("${START[@]}")
    if ((DISKS && generation == 0)); then
        args+=(--config "$WORK/host.yaml:$WORK/inputs/disks.yaml")
    fi
    timeout -k 10 240 "${NETCMD[@]}" "$CTL" run "${args[@]}" --run-id "test-$generation" "$@" \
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
verify_disks() {
    local generation=$1
    if [[ -z $NETNS ]]; then [[ $(guest hostname) == ks-disk-test ]]; fi
    guest sh -ec '
        test -x /d3/bin/busybox
        test ! -e /d2/bin/busybox
        for m in d0 d0-two d1 d1-two d2 d3 d4 d5 d6 d7 scratch empty; do
            if [ "$1" -gt 0 ]; then
                test "$(/bin/busybox cat /$m/marker)" = "$m-$1"
            fi
            echo "$m-$(($1+1))" >"/$m/marker"
        done
    ' check "$generation"
    python3 -I - "$WORK" <<'PY'
import concurrent.futures, os, socket, sys
def check(port):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(5)
        s.connect(sys.argv[1] + "/" + port)
        assert s.recv(1) == b"*"
        data = os.urandom(2048)
        s.sendall(data)
        s.shutdown(socket.SHUT_WR)
        assert s.makefile("rb").read() == port.encode() + data
with concurrent.futures.ThreadPoolExecutor(4) as pool:
    list(pool.map(check, ["49983", "49999"] * 8))
PY
    [[ $(wc -l <"$GVISOR_FORWARD_LOG") == 1 ]]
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
    if [[ -n $NETNS ]]; then
        [[ $(guest hostname) == ks-net-test ]]
        "${NETCMD[@]}" python3 -I - <<'PY'
import os, socket
with socket.create_connection(("192.0.2.2", 18080), 3) as s:
    data = os.urandom(16)
    s.sendall(data)
    assert s.makefile("rb").read(16) == data
PY
    fi
    if ((DISKS)); then verify_disks "$generation"; fi
    if ((generation)); then
        [[ $(guest cat /work/disk-generation) == "$generation" ]]
    fi
}
capture() {
    local id=$1
    guest sh -ec 'echo "$1" >/work/disk-generation' prepare "$id"
    if ((RETAIN)); then
        local permission
        printf -v permission '{"version":1,"sandbox_id":"%s","instance_id":"test-instance","run_id":"test-%s","checkpoint_id":"g%s","operation_id":"op-%s"}' "$SID" "$((id-1))" "$id" "$id"
        local -x SANDBOX_CHECKPOINT_RETIREMENT=$permission
    fi
    local client
    if ((DISKS)); then
        python3 -I - "$WORK" "$id" <<'PY' &
import pathlib, socket, sys
root = pathlib.Path(sys.argv[1])
with socket.socket(socket.AF_UNIX) as s:
    s.settimeout(30)
    s.connect(str(root / "49983"))
    assert s.recv(1) == b"*"
    (root / ("held-" + sys.argv[2])).touch()
    try:
        assert s.recv(1) == b""
    except ConnectionResetError:
        pass
PY
        client=$!
        for _ in {1..100}; do
            [[ -f $WORK/held-$id ]] && break
            sleep 0.05
        done
        [[ -f $WORK/held-$id ]]
    fi
    timeout -k 5 120 "$CTL" checkpoint create --snapshot=true --checkpoint "g$id" \
        --path-id gv --run-root "$WORK/run" --json >"$WORK/checkpoint-$id.json" 2>"$WORK/capture-$id.log"
    if ((DISKS)); then wait "$client"; fi
    wait "$RUN_PID"
    RUN_PID=""
    SNAPSHOT=$("$WORK/fixture" check "$WORK/base/gv/checkpoint" "g$id" "$WORK/checkpoint-$id.json")
}
reject_wrong_executor() {
    local rc=0
    # Use a host configuration valid for KVM as well, so the executor
    # mismatch is checked independently of hostname-only guest identity.
    local conf="$WORK/host.yaml"
    if ((DISKS)); then conf="$WORK/kvm.yaml"; fi
    timeout -k 3 20 "${NETCMD[@]}" "$CTL" run "${START[@]}" --restore "$SNAPSHOT" --executor kvm --run-id negative --config "$conf" \
        >"$WORK/mismatch.log" 2>&1 || rc=$?
    [[ $rc -gt 0 && $rc -lt 124 ]]
    grep -Fq 'executor mismatch: requested=kvm snapshot=gvisor' "$WORK/mismatch.log"
}

if ((DISKS)); then
    start 0 --executor gvisor
else
    start 0 --from "$E" --executor gvisor
fi
install_probe
verify 0
capture 1
reject_wrong_executor
start 1 --restore "$SNAPSHOT"
verify 1
capture 2
start 2 --restore "$SNAPSHOT" --executor auto
verify 2
if ((RETAIN)); then guest sh -ec 'echo stable >/work/witness; /bin/busybox sync'; fi
guest touch /run/lifecycle-probe/stop
wait "$RUN_PID"
RUN_PID=""
if ((RETAIN)); then
    ck="$WORK/base/gv/checkpoint"
    reset=(reset --checkpoint-dir "$ck" --sandbox-id "$SID" --instance-id test-instance --operation-id test-reset)
    if "$CTL" "${reset[@]}" --run-id test-1 >"$WORK/stale.log" 2>&1; then exit 1; fi
    ref=$("$CTL" "${reset[@]}" --run-id test-2)
    [[ $("$CTL" "${reset[@]}" --run-id test-2) == "$ref" ]]
    rel=${ref#file://}
    start 3 --from "$ck/${rel%%@*}" --executor gvisor
    [[ $(guest cat /work/witness) == stable ]]
    if ((DISKS)); then
        guest sh -ec '
            for m in d0 d0-two d1 d1-two d2 d3 d4 d5 d6 d7; do
                test "$(/bin/busybox cat /$m/marker)" = "$m-3"
            done
            test ! -e /scratch/marker
        '
    fi
    guest touch /run/lifecycle-probe/stop
    wait "$RUN_PID"
    RUN_PID=""
    echo "PASS managed retirement, stale owner rejection, idempotent Reset and cold restart"
fi
if ((DISKS)); then echo "PASS eight mixed disks, multi-projection, tmpfs, empty and concurrent loopback forwarding"; fi
if [[ -n $NETNS ]]; then
    [[ $(wc -l <"$WORK/peer.log") == 3 ]]
    echo "PASS gVisor TAP rebind, restore-hook UDP, TCP listener and incompatible MTU rejection"
fi
echo "PASS gVisor anonymous memory, MAP_SHARED, unlinked fd across two generations, lifecycle hooks, restore signals and executor selection"
