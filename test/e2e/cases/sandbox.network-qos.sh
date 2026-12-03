#!/usr/bin/env bash
# e2e-requires: ["docker","kvm","tun","userfaultfd"]
# Native virtio-net bandwidth/PPS limits and clearing captured policy on restore.
set -euo pipefail

source "${E2E_LIB:?E2E_LIB is required}/common.sh"
SANDBOXER_LIB="$E2E_LIB/sandboxer"
source "$SANDBOXER_LIB/tarstream.sh"

: "${E2E_WORKSPACE:?E2E_WORKSPACE is required}"
: "${WORK:?WORK is required}"
: "${OUT:?OUT is required}"
: "${E2E_IMAGE:?E2E_IMAGE is required}"

require_root
require_kvm
for command in docker ip mkfs.ext4 python3 sha256sum timeout truncate; do
    require_command "$command"
done
for binary in sandbox-ctl flatten-ctl cloud-hypervisor connector-ctl; do
    require_binary "$binary"
done
for file in sandbox-runtime.bundle vmlinux; do
    [ -f "$BIN/$file" ] || e2e_fail "missing prepared product: $file"
done
[ -r "$SANDBOXER_LIB/network_qos.py" ] || e2e_fail "missing prepared network QoS probe"
docker image inspect "$E2E_IMAGE" >/dev/null 2>&1 || e2e_fail "prepared E2E_IMAGE is not loaded"

mkdir -p "$WORK" "$OUT" "$WORK/run" "$WORK/snapshot"
RUN_ROOT="$WORK/run"
TAP_NAME="eq$((BASHPID % 1000000))"
RUNPID=""
cleanup() {
    local status=$?
    set +e
    if [ -n "$RUNPID" ] && kill -0 "$RUNPID" 2>/dev/null; then
        kill -TERM "$RUNPID" 2>/dev/null
        wait "$RUNPID" 2>/dev/null
    fi
    exit "$status"
}
trap cleanup EXIT

# Reuse the TAPFD fixture's host-owned /31 allocation without altering existing
# interfaces or routes. A handed-off nonpersistent TAP disappears on close.
declare -A HOST_IPV4_ADDRESSES=() HOST_IPV4_ROUTES=()
while read -r address; do
    HOST_IPV4_ADDRESSES["${address%/*}"]=1
done < <(ip -o -4 addr show | awk '{print $4}')
while read -r destination _; do
    [[ "$destination" == */* ]] && HOST_IPV4_ROUTES["$destination"]=1
done < <(ip -4 route show table all type unicast)
HOST_IP=""
for ((offset = 0; offset < 8192; offset++)); do
    slot=$(( (BASHPID + offset) % 8192 ))
    block=$((64 + slot / 128))
    host_byte=$(( (slot % 128) * 2 ))
    host_ip="169.254.$block.$host_byte"
    guest_ip="169.254.$block.$((host_byte + 1))"
    if [ -z "${HOST_IPV4_ROUTES[$host_ip/31]:-}" ] &&
       [ -z "${HOST_IPV4_ADDRESSES[$host_ip]:-}" ] &&
       [ -z "${HOST_IPV4_ADDRESSES[$guest_ip]:-}" ]; then
        HOST_IP="$host_ip"
        GUEST_IP="$guest_ip"
        break
    fi
done
[ -n "$HOST_IP" ] || e2e_fail "no unused TAPFD /31 is available"

ROOT_IMAGE="$WORK/root.img"
docker save "$E2E_IMAGE" | "$BIN/flatten-ctl" export --output "$ROOT_IMAGE" --no-progress
[ -s "$ROOT_IMAGE" ] || e2e_fail "flatten produced an empty root artifact"
ROOT_REF="$(plaintext_tarstream_ref "$ROOT_IMAGE")"
truncate -s 1G "$WORK/cold.diff.template"
mkfs.ext4 -q -F -O ^has_journal "$WORK/cold.diff.template"

write_config() {
    local output=$1 diff=$2 cold=$3 limited=$4
    cat >"$output" <<EOF
resources:
  capacity: { cpu: 1, memory: 512MiB }
  allocatable: { cpu: 1, memory: 512MiB }
EOF
    if [ "$limited" = 1 ]; then
        cat >>"$output" <<'EOF'
  network: { bandwidth: 128KiB, pps: 300 }
EOF
    elif [ "$limited" = low ]; then
        cat >>"$output" <<'EOF'
  network: { bandwidth: "0", pps: 10 }
EOF
    fi
    cat >>"$output" <<EOF
network:
  tapfd:
    exec: ["$BIN/connector-ctl", "tapfd", "get", "--new", "--host-cidr", "$HOST_IP/31",
           "--mac", "02:00:00:00:85:16", "--ip", "$GUEST_IP", "$TAP_NAME"]
  ip: $GUEST_IP/31
  mtu: 1400
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
EOF
    if [ "$cold" = 1 ]; then
        cat >>"$output" <<EOF
  cmdline: "console=hvc0"
  root:
    base: $ROOT_REF
    overlay: { diff: file://$diff, diff_template: file://$diff.template }
launch:
  args: ["-c", "import time; print('QOS-READY', flush=True); time.sleep(600)"]
  restart: never
EOF
    else
        cat >>"$output" <<EOF
  root:
    overlay: { diff: file://$diff }
EOF
    fi
}

start_vm() {
    local sid=$1 config=$2 snapshot=${3:-}
    local ready="$OUT/$sid.ready" log="$OUT/$sid.log"
    local args=()
    [ -z "$snapshot" ] || args+=(--restore "$snapshot")
    : >"$ready"
    timeout -k 10s 180 "$BIN/sandbox-ctl" run "${args[@]}" --config "$config" \
        --ch-binary "$BIN/cloud-hypervisor" --run-root "$RUN_ROOT" \
        --sandbox-id "$sid" --ready-fd 3 3>"$ready" >"$log" 2>&1 &
    RUNPID=$!
    for _ in $(seq 1 1200); do
        grep -q '^ready$' "$ready" && return 0
        kill -0 "$RUNPID" 2>/dev/null || break
        sleep 0.05
    done
    tail -80 "$ready" "$log" >&2 || true
    e2e_fail "$sid did not reach host readiness"
}

stop_vm() {
    kill -TERM "$RUNPID"
    wait "$RUNPID" 2>/dev/null || true
    RUNPID=""
}

probe() {
    local sid=$1 mode=$2 payload=$3
    python3 "$SANDBOXER_LIB/network_qos.py" \
        --sandbox-ctl "$BIN/sandbox-ctl" --sandbox-id "$sid" --run-root "$RUN_ROOT" \
        --host-ip "$HOST_IP" --guest-ip "$GUEST_IP" --mode "$mode" \
        --payload-size "$payload" --output "$OUT/$mode.json"
}

SID="qos-cold-$BASHPID"
write_config "$WORK/cold.yaml" "$WORK/cold.diff" 1 1
start_vm "$SID" "$WORK/cold.yaml"
# Capture an idle network before load, so restored Guests contain no traffic
# queued behind the source limiter. --resume keeps this cold VM for its probe.
"$BIN/sandbox-ctl" snapshot --sandbox-id "$SID" --output "$WORK/snapshot" \
    --run-root "$RUN_ROOT" --resume >"$OUT/snapshot.log" 2>&1 || {
    tail -80 "$OUT/snapshot.log" "$OUT/$SID.log" >&2 || true
    e2e_fail "network QoS snapshot failed"
}
SNAPSHOT="$WORK/snapshot/$SID.snapshot"
[ -f "$SNAPSHOT" ] || e2e_fail "snapshot output is missing"
SNAPSHOT_HASH="$(sha256sum "$SNAPSHOT" | awk '{print $1}')"
# 1200-byte UDP payloads stay below MTU. The bandwidth bucket dominates 300 PPS.
probe "$SID" bandwidth 1200
stop_vm

# Each measurement starts a new VM queue, so traffic queued behind one limit
# cannot contaminate the next measurement. All restore inputs use the same S.
SID_PPS="qos-pps-$BASHPID"
write_config "$WORK/pps.yaml" "$WORK/pps.diff" 0 1
start_vm "$SID_PPS" "$WORK/pps.yaml" "$SNAPSHOT"
# Small ordinary UDP frames make PPS dominate while both buckets are enabled.
probe "$SID_PPS" pps 64
stop_vm

SID_LOW="qos-low-$BASHPID"
write_config "$WORK/low.yaml" "$WORK/low.diff" 0 low
start_vm "$SID_LOW" "$WORK/low.yaml" "$SNAPSHOT"
python3 - "$RUN_ROOT/$SID_LOW/snap-state/config.json" <<'PY'
import json, sys
net = json.load(open(sys.argv[1]))["net"]
assert len(net) == 1
limiter = net[0]["rate_limiter_config"]
assert not limiter.get("bandwidth"), limiter
assert limiter["ops"]["size"] == 10, limiter
assert limiter["ops"]["refill_time"] == 1000, limiter
PY
probe "$SID_LOW" low-pps 64
stop_vm

SID_FREE="qos-free-$BASHPID"
write_config "$WORK/free.yaml" "$WORK/free.diff" 0 0
start_vm "$SID_FREE" "$WORK/free.yaml" "$SNAPSHOT"
python3 - "$RUN_ROOT/$SID_FREE/snap-state/config.json" <<'PY'
import json, sys
net = json.load(open(sys.argv[1]))["net"]
assert len(net) == 1
assert not net[0].get("rate_limiter_config"), net[0].get("rate_limiter_config")
PY
probe "$SID_FREE" unlimited 1200
stop_vm
[ "$(sha256sum "$SNAPSHOT" | awk '{print $1}')" = "$SNAPSHOT_HASH" ] || \
    e2e_fail "restore modified the source snapshot"

python3 - "$OUT" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
bandwidth = json.loads((root / "bandwidth.json").read_text())
pps = json.loads((root / "pps.json").read_text())
unlimited = json.loads((root / "unlimited.json").read_text())
for direction in ("guest_to_host", "host_to_guest"):
    assert unlimited[direction]["payload_bytes_per_second"] > 2 * bandwidth[direction]["payload_bytes_per_second"]
    assert unlimited[direction]["pps"] > 2 * pps[direction]["pps"]
PY

echo "PASS sandbox.network-qos.sh"
