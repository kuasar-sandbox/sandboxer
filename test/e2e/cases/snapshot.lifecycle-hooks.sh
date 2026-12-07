#!/usr/bin/env bash
# e2e-requires: ["docker","kvm","userfaultfd"]
# Guest-local subscriptions through source attach, recovery and independent forks of S.
set -euo pipefail
source "${E2E_LIB:?}/common.sh"
source "$E2E_LIB/sandboxer/readiness_helpers.sh"
source "$E2E_LIB/sandboxer/tarstream.sh"
source "$E2E_LIB/sandboxer/systemd_helpers.sh"
: "${WORK:?}" "${OUT:?}" "${LIFECYCLE_PROBE_BIN:?}"
require_root
require_kvm
for command in docker mkfs.ext4 pkill python3 timeout truncate; do require_command "$command"; done
for binary in sandbox-ctl flatten-ctl cloud-hypervisor; do require_binary "$binary"; done
mkdir -p "$WORK" "$OUT"
RUNPID=""
READINESS_WATCHDOG_PID=""
cleanup() {
    local status=$?
    set +e
    readiness_stop_watchdog
    if [ -n "$RUNPID" ]; then
        readiness_kill_session KILL "$RUNPID"
        wait "$RUNPID" 2>/dev/null
    fi
    systemd_cleanup_root_fixture
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
sha256sum "$BIN/sandbox-ctl" "$BIN/sandbox-runtime.bundle" "$BIN/vmlinux" "$BIN/cloud-hypervisor" "$LIFECYCLE_PROBE_BIN" >"$OUT/inputs.sha256"
systemd_prepare_root_fixture "$LIFECYCLE_PROBE_BIN"
mkdir -p "$WORK/fixture"

cat >"$WORK/fixture/init.sh" <<'GUEST'
set -eu
dir=/run/lifecycle-probe
mkdir -p "$dir"
chmod 1777 "$dir"
echo normal >"$dir/mode"
if [ "$1" = runtime ]; then
    systemctl daemon-reload
    systemctl enable checkpoint-required.service checkpoint-wanted.service
    test "$(systemctl show sandbox-quiesce.target -p ActiveState --value)" = inactive
fi
GUEST
cat >"$WORK/fixture/unit.sh" <<'GUEST'
set -eu
role=$1
dir=/run/lifecycle-probe
mode=$(cat "$dir/mode")
echo "$mode" >>"$dir/$role.log"
case "$mode:$role" in
    required-fail:required)
        i=0
        until test -f "$dir/slow-started" && tail -1 "$dir/main.events" | grep -q '^quiesce ' &&
                tail -1 "$dir/plugin.events" | grep -q '^quiesce '; do
            i=$((i+1)); test "$i" -lt 150; sleep 0.01
        done
        exit 1 ;;
    required-fail:wanted)
        touch "$dir/slow-started"
        sleep 1
        echo done >"$dir/slow-ended" ;;
    wanted-fail:wanted) exit 1 ;;
esac
GUEST
for role in required wanted; do
    relation=RequiredBy
    [ "$role" != wanted ] || relation=WantedBy
    cat >"$WORK/fixture/checkpoint-$role.service" <<UNIT
[Unit]
PartOf=sandbox-quiesce.target
Before=sandbox-quiesce.target
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/sh /opt/lifecycle-probe/unit.sh $role
TimeoutStartSec=3s
[Install]
$relation=sandbox-quiesce.target
UNIT
done

ctl_exec() {
    timeout -k 2 25 "$BIN/sandbox-ctl" exec --sandbox-id "$SID" --run-root "$SCENE/run" -- "$@"
}
start_run() {
    local phase=$1 expect=$2 ready="$SCENE/$1.ready" log="$REPORT/$1.run.log" reader_pid
    shift 2
    SID="lc-$phase-$$"
    RUN_ID="$SID-run"
    readiness_begin_capture "$ready"
    reader_pid=$READY_READER_PID
    readiness_exec_in_new_session "$BIN/sandbox-ctl" run "$@" \
        --ready-fd="$READY_WRITE_FD" --ch-binary "$BIN/cloud-hypervisor" \
        --run-root "$SCENE/run" --base-root "$SCENE/base" --sandbox-id "$SID" --run-id "$RUN_ID" >"$log" 2>&1 &
    RUNPID=$!
    readiness_close_parent_writer
    readiness_start_watchdog "$RUNPID" 420 10
    if [ "$expect" = failure ]; then
        local rc=0
        wait "$RUNPID" || rc=$?
        RUNPID=""
        readiness_stop_watchdog
        wait "$reader_pid"
        [ "$rc" -ne 0 ] && [ "$rc" -lt 128 ] || e2e_fail "$phase must return a restore error"
        if grep -qx ready "$ready"; then e2e_fail "$phase published ready with a blocked restore handler"; fi
        grep -Eiq 'lifecycle|deadline exceeded|restore.*timeout' "$log" || { tail -80 "$log" >&2; e2e_fail "$phase restore diagnostic"; }
        return
    fi
    readiness_wait_event "$ready" 1 control_ready "$RUNPID" &&
        readiness_wait_event "$ready" 2 ready "$RUNPID" &&
        readiness_assert_wire "$ready" "$reader_pid" $'control_ready\nready\n' || {
            tail -80 "$log" >&2; e2e_fail "$phase readiness";
        }
}
stop_run() {
    if [ "$mode" = off ]; then
        kill -TERM "$RUNPID"
        wait "$RUNPID" || true
    else
        timeout -k 2 20 "$BIN/sandbox-ctl" shutdown --sandbox-id "$SID" --run-id "$RUN_ID" --run-root "$SCENE/run" >"$REPORT/$RUN_ID.stop.log" 2>&1
        wait "$RUNPID"
    fi
    RUNPID=""
    readiness_stop_watchdog
}
capture() {
    local name=$1 expect=$2 action=${3:-snapshot} result="$REPORT/$1.json" rc=0
    local -a resume=(--resume)
    if [ "${4:-resume}" = retire ]; then resume=(); fi
    mkdir -p "$SCENE/$name"
    timeout -k 3 180 "$BIN/sandbox-ctl" "$action" --sandbox-id "$SID" --run-root "$SCENE/run" \
        --output "$SCENE/$name" "${resume[@]}" --json --timeout 160 >"$result" 2>"$REPORT/$name.log" || rc=$?
    if [ "$expect" = failure ]; then
        if [ "$rc" -eq 0 ] || [ "$rc" -eq 124 ] || ! grep -Eiq 'quiesce|lifecycle' "$REPORT/$name.log" "$result"; then
            cat "$result" "$REPORT/$name.log" >&2
            e2e_fail "$name must report a guest preparation failure"
        fi
        return
    fi
    if [ "$rc" -ne 0 ]; then cat "$result" "$REPORT/$name.log" >&2; e2e_fail "$name capture"; fi
    python3 - "$SCENE" "$result" "$name" "$action" <<'PY'
import json, pathlib, sys
root, report = map(pathlib.Path, sys.argv[1:3])
name, action = sys.argv[3:5]
data = json.loads(report.read_text())
for key, suffix in ([('snapshotRef','s'), ('sandboxRef','e')] if action == 'snapshot' else [('sandboxRef','e')]):
    ref = data[key]
    assert ref.startswith('file://') and pathlib.Path(ref[7:]).name == ref[7:], ref
    artifact = root / name / ref[7:]
    assert (artifact.parent / artifact.name.split('@', 1)[0]).is_file(), artifact
    (root / (name+'.'+suffix)).write_text('file://'+str(artifact)+'\n')
PY
}
check_events() {
    local phase=$1 expected=$2 role
    for role in main plugin; do
        ctl_exec /bin/cat "/run/lifecycle-probe/$role.events" >"$REPORT/$phase.$role"
    done
    python3 - "$REPORT/$phase.main" "$REPORT/$phase.plugin" "$expected" <<'PY'
import pathlib, sys
streams = [[line.split() for line in pathlib.Path(path).read_text().splitlines()] for path in sys.argv[1:3]]
assert streams[0] == streams[1], streams
records = streams[0]
assert all(len(row) == 2 for row in records), records
assert [r[0] for r in records] == sys.argv[3].split(), records
assert all(records[i][1] == records[i+1][1] for i in range(0, len(records), 2)), records
ids = [r[1] for r in records[::2]]
assert len(ids) == len(set(ids)), records
PY
}
cold_ready() {
    ctl_exec /bin/sh -ec 'for f in main plugin disabled; do
        i=0; while test ! -s "/run/lifecycle-probe/$f.ready"; do i=$((i+1)); test "$i" -lt 100; sleep 0.05; done
    done'
    ctl_exec /lifecycle-probe deny
}
set_mode() {
    ctl_exec /bin/sh -c 'echo "$1" >/run/lifecycle-probe/mode' sh "$1"
}

for mode in off runtime; do
    SCENE="$WORK/$mode" REPORT="$OUT/$mode"
    mkdir -p "$SCENE/run" "$SCENE/base" "$REPORT"
    python3 - "$SCENE" "$WORK/fixture" "$BIN" "$SYSTEMD_BASE_REF" "$SYSTEMD_DIFF_TEMPLATE" "$mode" <<'PY'
import json, pathlib, sys
root, fixture, binary = map(pathlib.Path, sys.argv[1:4])
base, template, mode = sys.argv[4:7]
resources = {'capacity': {'cpu': 1, 'memory': '512MiB'}, 'allocatable': {'cpu': 1, 'memory': '512MiB'}}
files = [{'path':'/opt/lifecycle-probe/'+name, 'content':(fixture/name).read_text()} for name in ('init.sh','unit.sh')]
files += [{'path':'/etc/systemd/system/'+p.name, 'content':p.read_text()} for p in fixture.glob('*.service')]
source = {'resources':resources, 'boot':{'kernel':'file://'+str(binary/'vmlinux'),
  'runtime':'file://'+str(binary/'sandbox-runtime.bundle'),'cmdline':'console=hvc0 printk.time=1',
  'root':{'base':base, 'overlay':{'diff':'file://'+str(root/'source.diff'),'diff_template':'file://'+template}}},
  'files':files,'init':[{'exec':'/bin/sh','args':['/opt/lifecycle-probe/init.sh',mode]}],
  'launch':{'systemd':mode,'exec':'/lifecycle-probe','args':['main'],'lifecycle_hook':True,
            'pid_namespace':'private','stop_grace_period':'2s',
            'plugin':[{'exec':'/lifecycle-probe','args':['plugin'],'user':'65534:65534','lifecycle_hook':True,'restart':'never'},
                      {'exec':'/lifecycle-probe','args':['disabled'],'restart':'never'}]}}
(root/'source.yaml').write_text(json.dumps(source))
for phase in ('clone-a','clone-b','cold','slow-restore'):
    boot = {'runtime':'file://'+str(binary/'sandbox-runtime.bundle'),
            'root':{'overlay':{'diff':'file://'+str(root/(phase+'.diff'))}}}
    if phase == 'cold':
        boot['kernel'] = 'file://'+str(binary/'vmlinux')
    (root/(phase+'.yaml')).write_text(json.dumps({'resources':resources,'boot':boot}))
PY
    start_run source success --config "$SCENE/source.yaml"
    cold_ready
    check_events startup ''
    capture first success
    check_events first 'quiesce resume'
    capture second success
    history='quiesce resume quiesce resume'
    check_events second "$history"
    if [ "$mode" = off ]; then
        for scenario in reject slow; do
            set_mode "$scenario"
            capture "$scenario" failure
            history+=' quiesce resume'
            check_events "$scenario-recovery" "$history"
        done
    else
        ctl_exec /bin/sh -ec 'test "$(wc -l </run/lifecycle-probe/required.log)" -eq 2; test "$(wc -l </run/lifecycle-probe/wanted.log)" -eq 2'
        set_mode required-fail
        capture required-fail failure
        # Whether completed or stopped, the prior transaction must have drained.
        ctl_exec /bin/sh -ec 'test -f /run/lifecycle-probe/slow-started
            test "$(systemctl show checkpoint-wanted.service -p ControlPID --value)" = 0
            before=$(cat /run/lifecycle-probe/slow-ended 2>/dev/null || :); sleep 1.2
            test "$before" = "$(cat /run/lifecycle-probe/slow-ended 2>/dev/null || :)"'
        history+=' quiesce resume'
        check_events required-recovery "$history"
        set_mode wanted-fail
        capture wanted-fail success
        history+=' quiesce resume'
        check_events wanted "$history"
    fi
    set_mode normal
    capture live-export success export
    history+=' quiesce resume'
    check_events live-export "$history"
    if [ "$mode" = off ]; then
        set_mode slow-restore
        capture retired success snapshot retire
        wait "$RUNPID" || e2e_fail "captured source retirement failed"
        RUNPID=""
        readiness_stop_watchdog
        start_run slow-restore failure --config "$SCENE/slow-restore.yaml" --restore "$(cat "$SCENE/retired.s")"
    else
        stop_run
    fi

    for phase in clone-a clone-b; do
        start_run "$phase" success --config "$SCENE/$phase.yaml" --restore "$(cat "$SCENE/first.s")"
        check_events "$phase-restored" 'quiesce restore'
        # Both clones must end exactly the round saved in S.
        [ "$(head -n1 "$REPORT/$phase-restored.main")" = "$(head -n1 "$REPORT/first.main")" ]
        capture "$phase-next" success
        check_events "$phase-next" 'quiesce restore quiesce resume'
        stop_run
    done

    start_run cold success --config "$SCENE/cold.yaml" --from "$(cat "$SCENE/live-export.e")"
    cold_ready
    check_events cold ''
    stop_run
done
echo 'PASS snapshot.lifecycle-hooks.sh'
