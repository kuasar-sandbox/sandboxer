#!/usr/bin/env bash
# Opt-in Linux amd64 integration. Use the same host setup as checkpoint.sh.
# Requires a static BusyBox, e2fsprogs and Python 3 with PyYAML.
set -euo pipefail
umask 077
: "${BIN:?directory with sandbox-ctl, vmlinux and sandbox-runtime.bundle}"
: "${SANDBOX_GVISOR_PATH:?path to the matching Kuasar runsc}"
BIN=$(realpath "$BIN")
export SANDBOX_GVISOR_PATH
SANDBOX_GVISOR_PATH=$(realpath "$SANDBOX_GVISOR_PATH")
BUSYBOX=$(realpath "${BUSYBOX:-/usr/bin/busybox}")
unset MANIFEST_KEY MANIFEST_CONFIG SANDBOX_CONFIG SANDBOX_RUN_ROOT SANDBOX_BASE_ROOT
cd "$(dirname "$0")/../.."
W=$(mktemp -d "${TEST_TMPDIR:-/tmp}/ks.XXXXXX")
pid=
cleanup() {
    local rc=$?
    if [[ -n $pid ]]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" || true
    fi
    if (( rc )); then tail -50 "$W/run.log" 2>/dev/null || true; fi
    rm -rf -- "$W"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
if [[ -z ${FIXTURE:-} ]]; then
    FIXTURE=$W/fixture
    CGO_ENABLED=0 go build -trimpath -o "$FIXTURE" ./test/fixtures/gvisorexec
fi
mkdir -p "$W"/{base,run,static,root/{bin,dev,proc,sys,tmp,run,etc,first,second,deep,control}}
cp "$BUSYBOX" "$W/root/bin/busybox"
ln -s busybox "$W/root/bin/sh"
echo hidden >"$W/root/first/marker"
echo original >"$W/static/marker"
cat >"$W/root/bin/run" <<'GUEST'
#!/bin/sh
n=0
trap 'n=$((n+1)); echo "$$ $n" >/tmp/state' USR1
echo "$$ $n" >/tmp/state
while [ ! -e /tmp/stop ]; do /bin/busybox sleep .1; done
/bin/busybox sleep .3
GUEST
chmod 755 "$W/root/bin/run"
for name in root static; do
    truncate -s 32M "$W/$name.raw"
    mkfs.ext4 -q -F -b 4096 -O ^has_journal,^metadata_csum_seed,^orphan_file -d "$W/$name" "$W/$name.raw"
done
truncate -s 4096 "$W/spare.raw"
GVISOR_TEST_DISKS=1 GVISOR_TEST_EXT4_ROOT=1 "$FIXTURE" pack "$W/inputs" "$W/spare.raw" \
    "$W/root.raw" "$BIN/vmlinux" "$BIN/sandbox-runtime.bundle" off
root=$(python3 -I -c 'import yaml,sys;print(yaml.safe_load(open(sys.argv[1]))["boot"]["root"]["base"])' "$W/inputs/disks.yaml")
cat >"$W/host.yaml" <<EOF
resources:
  capacity: {cpu: 1, memory: 512MiB}
  allocatable: {cpu: 1, memory: 256MiB}
boot:
  kernel: file://$BIN/vmlinux
  runtime: file://$BIN/sandbox-runtime.bundle
network: {}
usage: {enabled: true, sample_interval: 250ms, flush_interval: 5s}
EOF
cat >"$W/app.yaml" <<EOF
boot:
  root: {base: "$root"}
  disks:
    - {name: a, slot: {}}
    - {name: control, diff_template: "file://$W/static.raw"}
    - {name: b, slot: {size: 64MiB}}
mounts:
  - {type: disk, source: a, target: /first}
  - {type: disk, source: control, target: /control}
  - {type: disk, source: b, target: /second, subpath: data}
  - {type: disk, source: b, target: /deep, subpath: new/tree/leaf}
launch:
  exec: /bin/run
  restore_signal: SIGUSR1
  pid_namespace: shared
  systemd: "off"
  restart: never
  workdir: /
EOF
echo '{"kind":"disk","version":1,"size":33554432}' >"$W/a.json"
echo '{"kind":"disk","version":1,"size":67108864}' >"$W/b.json"
ctl=$BIN/sandbox-ctl
ctrl=(--path-id gv --run-root "$W/run")
target=(--sandbox-id "slots-$$" "${ctrl[@]}")
guest() { timeout 15 "$ctl" exec "${target[@]}" --tty=false -- /bin/busybox "$@"; }
bind_disk() { timeout 30 "$ctl" disk bind "${ctrl[@]}" --disk "$1" --disk-spec "$W/$2.json"; }
init=
start() {
    local generation=$1 cfg="$W/host.yaml" q n
    local args=(--executor gvisor)
    if (( generation )); then args=(--restore "$snap"); else cfg+=":$W/app.yaml"; fi
    timeout -k 10 180 "$ctl" run "${target[@]}" --base-root "$W/base" --enable-checkpoint \
        --tty=false --config "$cfg" --run-id "slots-$generation" "${args[@]}" >"$W/run.log" 2>&1 &
    pid=$!
    for _ in {1..100}; do
        kill -0 "$pid" || return 1
        if read -r q n < <(guest cat /tmp/state 2>/dev/null) && [[ $n == "$generation" ]]; then
            if [[ -z $init ]]; then init=$q; fi
            [[ $init == "$q" ]]
            return
        fi
        sleep .15
    done
    return 1
}
restore() {
    timeout 75 "$ctl" checkpoint create --snapshot=true --checkpoint "cp$1" "${ctrl[@]}" --json >"$W/result"
    wait "$pid"
    pid=
    snap=$("$FIXTURE" check "$W/base/gv/checkpoint" "cp$1" "$W/result")
    start "$1"
}
# Compare exactly the activated filesystems with statfs. Never probe a
# dormant directory while checking that usage left it dormant.
usage() {
    local ids=$1
    shift
    guest stat -f -c '%b %f %S %s' "$@" >"$W/blocks"
    for _ in {1..30}; do
        "$ctl" usage "${target[@]}" --base-root "$W/base" >"$W/usage"
        if python3 -I - "$W" "$ids" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
gauges = json.loads((p / "usage").read_bytes())["live"]["gauges"]
got = {g["name"]: int(g["last_value_bytes"]) for g in gauges
       if g["name"].startswith("filesystem.") and g["status"] == "ok"}
keys = ["filesystem.root"] + ["filesystem.disk-" + i for i in sys.argv[2]]
rows = (p / "blocks").read_text().splitlines()
assert len(rows) == len(keys)
want = {}
for key, row in zip(keys, rows):
    total, free, fragment, size = map(int, row.split())
    want[key] = (total - free) * (fragment or size)
sys.exit(got != want)
PY
        then return; fi
        sleep .25
    done
    cat "$W/usage" >&2
    return 1
}

start 0
restore 1
[[ $(guest cat /control/marker) == original ]]
if guest cat /first/marker; then exit 1; fi
if bind_disk b a >"$W/error" 2>&1; then exit 1; fi
grep -q disk_capacity "$W/error"
bind_disk b b
usage 1 / /control
guest sh -ec 'echo deep >/deep/marker'
usage 12 / /control /deep
restore 2
[[ $(guest cat /deep/marker) == deep ]]
guest sh -ec 'echo second >/second/marker'
bind_disk a a
bind_disk a a
if bind_disk a b >"$W/error" 2>&1; then exit 1; fi
grep -q disk_conflict "$W/error"
restore 3
usage 12 / /control /deep
guest sh -ec 'echo first >/first/marker'
restore 4
[[ $(guest cat /first/marker) == first && $(guest cat /second/marker) == second ]]
[[ $(guest cat /control/marker) == original && $(guest cat /deep/marker) == deep ]]
usage 012 / /first /control /deep
guest touch /tmp/stop
wait "$pid"
pid=
echo "PASS mixed slots, first access, usage and four memory restores"
