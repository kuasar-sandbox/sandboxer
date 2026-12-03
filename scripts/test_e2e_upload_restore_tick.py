#!/usr/bin/env python3
"""Exercise the rewritten snapshot sequences, including parent-shell output drain."""
import os
import json
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
CASES = ROOT / "test/e2e/cases"
ENV = {k: v for k, v in os.environ.items() if k not in ("BASH_ENV", "ENV")}
NONCE = "0123456789abcdef0123456789abcdef"


def function(source, name):
    match = re.search(r"(?ms)^" + name + r"\(\) \{.*?^\}", source)
    assert match, name
    return match.group()


class SnapshotTickTests(unittest.TestCase):
    def test_snapshot_phases_read_drained_output(self):
        phases = [("snapshot.remote-roundtrip.sh", 1, "SNAP1_TICK")]
        phases += [("snapshot.remote-chain.sh", n, f"TICK{n}") for n in (1, 2, 3)]
        for name, ordinal, counter in phases:
            source = (CASES / name).read_text()
            begin = source.index(f"SNAP{ordinal}=$(")
            sample = r'^SOURCE_NONCE=[^\n]+' if ordinal == 1 else r'^' + counter + r'=\$\(last_tick[^\n]+'
            end = re.search(r"(?m)" + sample, source[begin:])
            self.assertIsNotNone(end)
            sequence = source[begin:begin + end.end()]
            helpers = (ROOT / "test/e2e/lib/capture_publish.sh").read_text() + "\n" + function(source, "last_tick")
            if "snapshot_upload" in sequence:
                helpers += "\n" + function(source, "snapshot_upload")
                use = next(line for line in source.splitlines() if "wait_tick " in line and f"{counter} + 3" in line)
            else:
                use = next(line for line in source.splitlines() if line.startswith("WANT=$((SNAP1_TICK"))
                use += '\n[[ "$WANT" == 25 ]]'
            with self.subTest(case=name, snapshot=ordinal), tempfile.TemporaryDirectory() as directory:
                work = Path(directory)
                binary = work / "sandbox-ctl"
                binary.write_text('''#!/bin/bash
case "$1" in
 snapshot)
   printf "TICK 17 DISK blk0=TICK00000000 NONCE=%s\\n" "$TEST_NONCE" >> "$TEST_LOG"
   printf '{"snapshotRef":"file://capture.snapshot","sandboxRef":"file://capture.sandbox"}\\n'
   ;;
 publish)
   printf '{"snapshotRef":"manifest://%064d@runtime:runtime.bundle:digest:%064d","sandboxRef":"manifest://%064d"}\\n' 1 2 3
   ;;
 *) exit 1 ;;
esac
''')
                binary.chmod(0o755)
                setup = r'''
WORK=$TEST_WORK; BIN=$WORK; OUT=$WORK; RUN_ROOT=$WORK/run
SOURCE_NONCE=$TEST_NONCE
LOG1=$WORK/source.log; LOG2=$LOG1; LOG3=$LOG1; LOG4=$LOG1
export TEST_LOG=$LOG1
SID1=source; SID2=source; SID3=source
printf 'TICK 10 DISK blk0=TICK00000000 NONCE=%s\n' "$TEST_NONCE" > "$LOG1"
mkfifo "$WORK/drain"
( read -r _ < "$WORK/drain"; printf 'TICK 22 DISK blk0=TICK00000000 NONCE=%s\n' "$TEST_NONCE" >> "$LOG1" ) &
source_pid=$!
STORE_PID=$source_pid
PID1=$source_pid; PID2=$source_pid; PID3=$source_pid; PID4=$source_pid
PIDS=("$source_pid")
trap 'kill "$source_pid" 2>/dev/null || :; builtin wait "$source_pid" 2>/dev/null || :' EXIT
source_shell=$BASHPID
wait() {
    [[ $BASHPID == "$source_shell" ]] || return 1
    printf 'drain\n' > "$WORK/drain"
    builtin wait "$@"
}
e2e_fail() { echo "$*" >&2; exit 1; }
wait_tick() { [[ "$2" == 25 ]]; }
'''
                result = subprocess.run(["bash", "-euo", "pipefail", "-c", setup + helpers + "\n" + sequence + "\n" + use],
                                        env={**ENV, "TEST_WORK": directory, "TEST_NONCE": NONCE}, capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_missing_or_invalid_final_record_fails(self):
        invalid = ("", f"TICK nope DISK blk0=TICK00000000 NONCE={NONCE}\n",
                   f"TICK 22 DISK blk0=CORRUPTED NONCE={NONCE}\n",
                   f"TICK 21 DISK blk0=TICK00000000 NONCE={NONCE}\nTICK 22 DISK blk0=CORRUPTED NONCE={NONCE}\n",
                   "TICK 22\nDISK blk0=TICK00000000\n", "TICK 22 DISK blk0=TICK00000000\n",
                   "TICK 22 DISK blk0=TICK00000000 NONCE=ffffffffffffffffffffffffffffffff\n")
        for name in ("snapshot.remote-roundtrip.sh", "snapshot.remote-chain.sh", "snapshot.local-merge.sh"):
            helper = function((CASES / name).read_text(), "last_tick")
            for content in invalid:
                with self.subTest(case=name, content=content), tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "source.log"
                    path.write_text(content)
                    result = subprocess.run(["bash", "-euo", "pipefail", "-c", helper + '\nlast_tick "$1"', "test", str(path)],
                                            env={**ENV, "SOURCE_NONCE": NONCE}, capture_output=True, text=True, timeout=5)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("missing or invalid final TICK", result.stderr)

    def test_restored_tick_requires_captured_process_nonce(self):
        for name in ("snapshot.remote-roundtrip.sh", "snapshot.remote-chain.sh", "snapshot.local-merge.sh"):
            helper = function((CASES / name).read_text(), "wait_tick")
            call = 'wait_tick "$1" "$$" 25' if name == "snapshot.local-merge.sh" else 'wait_tick "$1" 25 "$$"'
            setup = 'seq() { printf "1\\n"; }; sleep() { :; }; e2e_fail() { exit 1; };\n'
            for label, record, accepted in (
                ("retained process", f"TICK 25 DISK blk0=TICK00000000 NONCE={NONCE}\n", True),
                ("cold process caught up", "TICK 25 DISK blk0=TICK00000000 NONCE=ffffffffffffffffffffffffffffffff\n", False),
                ("disk corruption", f"TICK 25 DISK blk0=CORRUPTED NONCE={NONCE}\n", False),
                ("missing process identity", "TICK 25 DISK blk0=TICK00000000\n", False),
            ):
                with self.subTest(case=name, record=label), tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "restore.log"
                    path.write_text(record)
                    result = subprocess.run(["bash", "-euo", "pipefail", "-c", setup + helper + "\n" + call,
                                             "test", str(path)], env={**ENV, "SOURCE_NONCE": NONCE},
                                            capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode == 0, accepted, result.stdout + result.stderr)



class RuntimeCompatibilityIdentityTests(unittest.TestCase):
    def test_restore_requires_same_memory_nonce_and_progress(self):
        source = (CASES / "snapshot.runtime-compat.sh").read_text()
        predicate = function(source, "wait_progress")
        setup = 'seq() { printf "1\\n"; }; sleep() { :; }; e2e_fail() { exit 1; };\n'
        for record, accepted in (
            (f"TICK 25 NONCE={NONCE}\n", True),
            (f"TICK 24 NONCE={NONCE}\n", False),
            ("TICK 100000 NONCE=ffffffffffffffffffffffffffffffff\n", False),
            ("TICK 25\n", False),
            (f"TICK 25 NONCE={NONCE} extra\n", False),
            ("", False),
        ):
            with self.subTest(record=record), tempfile.TemporaryDirectory() as directory:
                log = Path(directory) / "restore.log"
                log.write_text(record)
                result = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", setup + predicate +
                     '\nwait_progress "$1" "$$" 25 "$TEST_NONCE"', "test", str(log)],
                    env={**ENV, "TEST_NONCE": NONCE}, capture_output=True, text=True, timeout=5,
                )
                self.assertEqual(result.returncode == 0, accepted, result.stdout + result.stderr)


class RestoreConfigIdentityTests(unittest.TestCase):
    def exercise(self, final_record, restored_log):
        source = (CASES / "snapshot.restore-config.sh").read_text()
        begin = source.index('"$BIN/sandbox-ctl" snapshot --sandbox-id "$SID1"')
        capture = source[begin:source.index('\nSNAPSHOT=', begin)]
        predicate = function(source, "restored_process_progressed")
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            (work / "restore.log").write_text(restored_log)
            binary = work / "sandbox-ctl"
            binary.write_text('#!/bin/bash\nprintf "TICK 17 ID=none NONCE=%s\\n" "$TEST_NONCE" >> "$TEST_LOG"\n')
            binary.chmod(0o755)
            setup = r'''
WORK=$TEST_WORK; BIN=$WORK; OUT=$WORK; SID1=source
LOG1=$WORK/source.log; LOG2=$WORK/restore.log
export TEST_LOG=$LOG1
printf 'TICK 10 ID=none NONCE=%s\n' "$TEST_NONCE" > "$LOG1"
mkfifo "$WORK/drain"
( read -r _ < "$WORK/drain"; printf '%s' "$FINAL_RECORD" > "$LOG1" ) &
PID1=$!
source_pid=$PID1
trap 'kill "$source_pid" 2>/dev/null || :; builtin wait "$source_pid" 2>/dev/null || :' EXIT
source_shell=$BASHPID
wait() {
    [[ $BASHPID == "$source_shell" ]] || return 1
    printf 'drain\n' > "$WORK/drain"
    builtin wait "$@"
}
e2e_fail() { echo "$*" >&2; exit 1; }
'''
            check = '\nrestored_process_progressed || e2e_fail "restored identity or progress failed"\n'
            return subprocess.run(["bash", "-euo", "pipefail", "-c", setup + capture + "\n" + predicate + check],
                                  env={**ENV, "TEST_WORK": directory, "TEST_NONCE": NONCE,
                                       "FINAL_RECORD": final_record}, capture_output=True, text=True, timeout=5)

    def test_capture_drains_output_before_matching_identity_and_progress(self):
        result = self.exercise(f"TICK 22 ID=none NONCE={NONCE}\n",
                               f"TICK 23 ID=none NONCE={NONCE}\nTICK 25 ID=none NONCE={NONCE}\n")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_cold_restart_or_missing_progress_cannot_pass(self):
        for record in ("TICK 100000 ID=none NONCE=ffffffffffffffffffffffffffffffff\n",
                       f"TICK 24 ID=none NONCE={NONCE}\n", f"TICK 25 ID=clone-42 NONCE={NONCE}\n",
                       "TICK 25 ID=none\n", f"TICK 25 ID=none NONCE={NONCE} extra\n", ""):
            with self.subTest(record=record):
                result = self.exercise(f"TICK 22 ID=none NONCE={NONCE}\n", record)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("restored identity or progress failed", result.stderr)

    def test_different_process_cannot_be_hidden_by_a_matching_record(self):
        result = self.exercise(f"TICK 22 ID=none NONCE={NONCE}\n",
                               f"TICK 25 ID=none NONCE={NONCE}\n"
                               "TICK 26 ID=none NONCE=ffffffffffffffffffffffffffffffff\n")
        self.assertNotEqual(result.returncode, 0)

    def test_missing_or_malformed_final_source_record_fails(self):
        for record in ("", "TICK 22 ID=none\n", "TICK nope ID=none NONCE=" + NONCE + "\n",
                       f"TICK 22 ID=none NONCE={NONCE}\nTICK broken\n"):
            with self.subTest(record=record):
                result = self.exercise(record, f"TICK 25 ID=none NONCE={NONCE}\n")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("missing or invalid final source process record", result.stderr)


class LocalRestoreTickTests(unittest.TestCase):
    def exercise(self, final_record, restored_log):
        source = (CASES / "snapshot.restore.sh").read_text()
        # Execute the real capture/sample and restored-progress sequences.
        start = source.index("PY_DIO\n", source.index('"$OUT/dio-before.json" <<')) + len("PY_DIO\n")
        sequence = source[start:source.index('\nmv "$CAPTURE_RUNTIME"', start)]
        start = source.index('WANT_TICK=')
        progress = source[start:source.index('\nkill -TERM "$SBPID2"', start)]
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            (work / 'restore.log').write_text(restored_log)
            binary = work / 'sandbox-ctl'
            binary.write_text('#!/bin/bash\nprintf "TICK 17\\n" >> "$TEST_LOG"\ntouch "$TEST_SNAPSHOT"\n')
            binary.chmod(0o755)
            probe = work / 'initial-probe'
            probe.write_text('#!/bin/bash\nprintf \'%s\\n\' \'{"token":"fixture","state":"started"}\'\n')
            probe.chmod(0o755)
            setup = r'''
WORK=$TEST_WORK; BIN=$WORK; CAPTURE_BIN=$BIN; OUT=$WORK; SID1=source
LAUNCH_RECOVERY_BIN=$WORK/initial-probe
mkdir "$WORK/snapshot"
LOG1=$WORK/source.log; LOG2=$WORK/restore.log
export TEST_LOG=$LOG1 TEST_SNAPSHOT=$WORK/snapshot/source.snapshot
printf 'TICK 10\n' > "$LOG1"
mkfifo "$WORK/drain"
( read -r _ < "$WORK/drain"; printf '%s' "$FINAL_RECORD" > "$LOG1" ) &
SBPID1=$!
source_pid=$SBPID1
trap 'kill "$source_pid" 2>/dev/null || :; builtin wait "$source_pid" 2>/dev/null || :' EXIT
source_shell=$BASHPID
wait() {
    [[ $BASHPID == "$source_shell" ]] || return 1
    printf 'drain\n' > "$WORK/drain"
    builtin wait "$@"
}
readiness_stop_watchdog() { :; }
e2e_fail() { echo "$*" >&2; exit 1; }
sleep() { :; }
SBPID2=$$
'''
            return subprocess.run(['bash', '-euo', 'pipefail', '-c', setup + sequence + '\n' + progress],
                                  env={**ENV, 'TEST_WORK': directory, 'FINAL_RECORD': final_record},
                                  capture_output=True, text=True, timeout=10)

    def test_capture_preparation_and_output_drain_advance_the_counter(self):
        result = self.exercise('TICK 10\nTICK 17\nTICK 22\n', 'TICK 23\nTICK 24\nTICK 25\n')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('Captured cold counter: 22', result.stdout)

    def test_missing_or_malformed_final_sample_fails(self):
        for record in ('', 'TICK nope\n', 'TICK 22suffix\n', 'TICK 21\nTICK nope\n',
                       'TICK 21\nTICK\n', 'TICK 21\nTICK\t22\n'):
            with self.subTest(record=record):
                result = self.exercise(record, 'TICK 25\n')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('missing or invalid final cold TICK', result.stderr)

    def test_restore_without_required_progress_fails(self):
        result = self.exercise('TICK 22\n', 'TICK 23\nTICK 24\n')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('restored counter did not continue past captured state', result.stderr)


class LocalRestoreBindingTests(unittest.TestCase):
    def test_renamed_primary_without_captured_boot_files_preserves_shared_inputs(self):
        source = (CASES / 'snapshot.restore.sh').read_text()
        begin = source.index('CAPTURE_KERNEL=')
        prepare = source[begin:source.index('\n# Retain the primary', begin)]
        begin = source.index('cat >"$WORK/cold.yaml"')
        cold_config = source[begin:source.index('\nEOF', begin) + len('\nEOF')]
        begin = source.index('mv "$CAPTURE_RUNTIME"')
        relocate = source[begin:source.index('\nSID2=', begin)]
        begin = source.index('python3 - "$WORK/runtime/$SID2/snap-state/config.json"')
        check_pmem = source[begin:source.index('\nPY\n', begin) + len('\nPY\n')]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work, shared = root / 'work', root / 'shared-bin'
            shared.mkdir()
            fixtures = {'vmlinux': b'shared kernel', 'sandbox-runtime.bundle': b'shared runtime'}
            for name, content in fixtures.items():
                (shared / name).write_bytes(content)
            (work / 'snapshot').mkdir(parents=True)
            (work / 'snapshot/source.snapshot').write_bytes(b'source snapshot')
            setup = r'''
WORK=$TEST_WORK; BIN=$TEST_BIN; CAPTURE_BIN=$BIN; TAP_NAME=restore-test
ROOT_REF=file:///fixture/root; DIFF=$WORK/root.diff
DIO_LAUNCH_ARGS='["-c","pass"]'
mkdir -p "$WORK/capture-runtime" "$WORK/deploy-runtime"
e2e_fail() { echo "$*" >&2; exit 1; }
'''
            result = subprocess.run(['bash', '-euo', 'pipefail', '-c',
                                     setup + prepare + '\n' + cold_config + '\n' + relocate],
                                    env={**ENV, 'TEST_WORK': str(work), 'TEST_BIN': str(shared)},
                                    capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            cold = (work / 'cold.yaml').read_text()
            restored = (work / 'restore.yaml').read_text()
            cold_kernel = Path(re.search(r'(?m)^  kernel: file://(.+)$', cold)[1])
            old_runtime = Path(re.search(r'(?m)^  runtime: file://(.+)$', cold)[1])
            restore_kernel = Path(re.search(r'(?m)^  kernel: file://(.+)$', restored)[1])
            primary = Path(re.search(r'(?m)^  runtime: file://(.+)$', restored)[1])
            self.assertTrue(cold_kernel.is_relative_to(work))
            self.assertEqual(restore_kernel, cold_kernel)
            self.assertFalse(cold_kernel.exists())
            self.assertFalse(old_runtime.exists())
            self.assertNotEqual(primary.name, old_runtime.name)
            self.assertEqual(primary.read_bytes(), fixtures['sandbox-runtime.bundle'])
            fallback = primary.parent / old_runtime.name
            self.assertFalse(fallback.exists())
            for name, content in fixtures.items():
                self.assertEqual((shared / name).read_bytes(), content)
            state = work / 'runtime/restored/snap-state/config.json'
            state.parent.mkdir(parents=True)
            # Exercise the real e2e assertion, including rejection of the old expectation.
            for selected, expected_status in ((primary, 0), (fallback, 1)):
                with self.subTest(selected=selected.name):
                    state.write_text(json.dumps({'pmem': [{'file': str(selected)}]}))
                    result = subprocess.run(['bash', '-euo', 'pipefail', '-c', check_pmem],
                                            env={**ENV, 'WORK': str(work), 'SID2': 'restored',
                                                 'DEFAULT_RUNTIME': str(primary)},
                                            capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode, expected_status, result.stdout + result.stderr)


class StartupFailureDiagnosticsTests(unittest.TestCase):
    def invoke(self, path, live=False, broken_diagnostic=False):
        helper = function((CASES / 'snapshot.restore.sh').read_text(), 'startup_failure')
        setup = 'e2e_fail() { echo "FAIL: $*" >&2; exit 1; }\n'
        if broken_diagnostic:
            setup += 'python3() { return 42; }\n'
        setup += ('sleep 30 &\n' if live else '(exit 23) &\n')
        setup += 'pid=$!\ntrap \'kill "$pid" 2>/dev/null || :; wait "$pid" 2>/dev/null || :\' EXIT\n'
        if not live:
            setup += 'wait "$pid" || :\n'
        result = subprocess.run(['bash', '-euo', 'pipefail', '-c',
                                 helper + '\n' + setup + '\nstartup_failure "$1" "$pid" cold-ready "$SECONDS"',
                                 'test', str(path)], capture_output=True, text=True, timeout=5,
                                env={**ENV, 'BIN': str(ROOT / 'bin'),
                                     'SANDBOXER_LIB': str(ROOT / 'test/e2e/lib')})
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('FAIL: cold-ready run missed readiness', result.stderr)
        rows = [line.removeprefix('snapshot startup: ') for line in result.stderr.splitlines()
                if line.startswith('snapshot startup: ')]
        return result, json.loads(rows[0]) if rows else None

    def test_exited_child_reports_bounded_redacted_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, 'cold.log')
            path.write_text('private-secret\n' * 10000 + 'permission denied token=private-secret\n'
                            '[sandbox-ctl] CH exited code=7\n')
            result, summary = self.invoke(path)
            self.assertEqual(summary['child_returncode'], 23)
            self.assertEqual(summary['ch_exit_codes'], [7])
            self.assertEqual(summary['marker_counts']['permission denied'], 1)
            self.assertEqual(summary['scanned_tail_bytes'], 65536)
            self.assertTrue(summary['tail_truncated'])
            self.assertNotIn('deadline_seconds', summary)
            self.assertNotIn('private-secret', result.stderr)

    def test_live_child_diagnostic_does_not_wait_for_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            _, summary = self.invoke(Path(directory, 'missing.log'), live=True)
            self.assertIsNone(summary['child_returncode'])
            self.assertTrue(summary['log_unavailable'])

    def test_unsafe_logs_and_diagnostic_failure_preserve_original_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            secret = root / 'secret'
            secret.write_text('private-secret')
            link = root / 'link'
            link.symlink_to(secret)
            fifo = root / 'fifo'
            os.mkfifo(fifo)
            for path in (link, fifo, root / 'missing'):
                with self.subTest(path=path.name):
                    result, summary = self.invoke(path)
                    self.assertTrue(summary['log_unavailable'])
                    self.assertNotIn('private-secret', result.stderr)
            _, summary = self.invoke(secret, broken_diagnostic=True)
            self.assertIsNone(summary)


class RestoreFailureDiagnosticsTests(unittest.TestCase):
    def summary(self, log, probe):
        result = subprocess.run([
            'python3', '-B', str(ROOT / 'test/e2e/lib/restore_dio_diagnostics.py'),
            str(log), str(probe), 'running', '0'], env={**ENV, 'BIN': str(ROOT / 'bin')},
            capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn('private-secret', result.stdout + result.stderr)
        return json.loads(result.stdout.removeprefix('snapshot restore failure: '))

    def test_distinguishes_framing_from_incomplete_work_and_redacts(self):
        with tempfile.TemporaryDirectory() as directory:
            log, probe = (Path(directory) / name for name in ('restore.log', 'probe.json'))
            log.write_text('private-secret\n' * 10000 + 'prefix DIO-COMPLETE\n'
                           'TICK 42\n[sandbox-ctl] CH exited code=7\n')
            probe.write_text(json.dumps({'trigger_present': True, 'state': {
                'phase': 'complete', 'cold_control_mismatches': 0, 'mismatches': [0] * 16,
                'warm_mismatches': [0] * 16, 'corrupt_regions': 0, 'secret': 'private-secret'}}))
            summary = self.summary(log, probe)
            self.assertEqual(summary['DIO-COMPLETE'], {'occurrences': 1, 'exact_lines': 0})
            self.assertEqual(summary['last_ticks'], [42])
            self.assertEqual(summary['ch_exit_codes'], [7])
            self.assertEqual(summary['scanned_tail_bytes'], 65536)
            self.assertTrue(summary['tail_truncated'])
            self.assertEqual(summary['guest_state']['phase'], 'complete')
            self.assertTrue(summary['guest_state']['trigger_present'])
            self.assertNotIn('secret', summary['guest_state'])

    def test_unsafe_missing_or_oversized_probe_does_not_block_or_leak(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            secret = root / 'secret'; secret.write_text('private-secret')
            link = root / 'link'; link.symlink_to(secret)
            fifo = root / 'fifo'; os.mkfifo(fifo)
            oversized = root / 'oversized'; oversized.write_bytes(b'x' * 8193)
            for path in (link, fifo, root / 'missing', oversized):
                with self.subTest(path=path.name):
                    summary = self.summary(path, path)
                    self.assertTrue(summary['guest_state_unavailable'])
            bad = root / 'bad.json'
            bad.write_text(json.dumps({'trigger_present': 'private-secret', 'state': {
                'phase': 'private-secret', 'mismatches': ['private-secret'] * 16}}))
            self.assertEqual(self.summary(secret, bad)['guest_state'], {})

    def test_failed_probe_is_bounded_and_original_failure_survives(self):
        helper = function((CASES / 'snapshot.restore.sh').read_text(), 'restore_failure_diagnostics')
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            binary = work / 'sandbox-ctl'
            binary.write_text('#!/bin/bash\nexec sleep 30\n')
            binary.chmod(0o755)
            (work / 'restore.log').write_text('TICK 23\n')
            setup = r'''
WORK=$TEST_WORK; OUT=$WORK; BIN=$WORK; LOG2=$WORK/restore.log; SID2=restore
sleep 30 &
SBPID2=$!
trap 'kill "$SBPID2" 2>/dev/null || :; wait "$SBPID2" 2>/dev/null || :' EXIT
set +e
'''
            result = subprocess.run(['bash', '-euo', 'pipefail', '-c',
                                     helper + '\n' + setup + '\nrestore_failure_diagnostics || true\nexit 17'],
                                    env={**ENV, 'TEST_WORK': directory, 'BIN': directory,
                                         'SANDBOXER_LIB': str(ROOT / 'test/e2e/lib')},
                                    capture_output=True, text=True, timeout=8)
            self.assertEqual(result.returncode, 17, result.stdout + result.stderr)
            row = next(line for line in result.stderr.splitlines()
                       if line.startswith('snapshot restore failure: '))
            summary = json.loads(row.removeprefix('snapshot restore failure: '))
            self.assertEqual(summary['probe_status'], 124)
            self.assertEqual(summary['last_ticks'], [23])
            self.assertTrue(summary['guest_state_unavailable'])




class PendingMemoryRestoreTests(unittest.TestCase):
    source = (CASES / 'snapshot.checkpoint-memory.sh').read_text()
    helpers = '\n'.join(function((CASES / 'snapshot.checkpoint-memory.sh').read_text(), name) for name in
                        ('owner_enospc', 'check_pending_memory', 'start'))

    def test_owner_enospc_classification_is_exact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); log = root / 'attempt.log'; checkpoint = root / 'checkpoint'
            valid = ('2026/11/20 06:07:13.112621 [sandbox-ctl run --restore] '
                     'restore BudgetAtSnapshot reserved=536870912 (balloon target/current=0/0)\n'
                     'restore exited before readiness\n'
                     f'write {checkpoint}/.owner-1753911645: no space left on device\n')
            samples = [(valid, True),
                       (valid.replace(str(checkpoint), str(root / 'other')), False),
                       (valid.replace('write ', 'read '), False),
                       (valid.replace('.owner-', '.memory-record-'), False),
                       (valid.replace('no space left on device', 'permission denied'), False),
                       (valid + 'additional failure\n', False),
                       ('permission denied\n' + valid, False),
                       (valid.replace('restore BudgetAtSnapshot', 'failed BudgetAtSnapshot'), False),
                       (valid.replace('restore exited before readiness\n', ''), False)]
            for content, accepted in samples:
                with self.subTest(content=content):
                    log.write_text(content)
                    result = subprocess.run(['bash', '-euo', 'pipefail', '-c',
                        function(self.source, 'owner_enospc') + '\nowner_enospc "$LOG"'],
                        env={**ENV, 'CP_DIR': str(checkpoint), 'LOG': str(log)},
                        capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)

    def run_control(self, mode, label='resumed', clock_jump=False):
        import hashlib
        with tempfile.TemporaryDirectory(prefix='ram-e2e-') as directory:
            root = Path(directory); checkpoint = root / 'cp'; runroot = root / 'run'
            checkpoint.mkdir(); runroot.mkdir(); service = runroot / '.km-test'; service.mkdir()
            record_path = checkpoint / 'memory' / hashlib.sha256(b'first').hexdigest() / ('a' * 32 + '.json')
            record_path.parent.mkdir(parents=True)
            pin = Path(str(record_path) + '.ram.lock'); pin.write_bytes(bytes(range(32)))
            st = service.stat(); ram = pin.stat()
            start = int(Path(f'/proc/{os.getpid()}/stat').read_text().rsplit(')', 1)[1].split()[19])
            holder = {'pid': os.getpid(), 'start_time': start, 'socket_path': str(service / 'm.sock'),
                      'directory': {'path': str(service), 'device': st.st_dev, 'inode': st.st_ino},
                      'ram_lock': {'device': ram.st_dev, 'inode': ram.st_ino, 'nonce': pin.read_bytes().hex()}}
            record = {'version': 1, 'producer': {'sandbox_id': 'fixture', 'instance_id': 'instance', 'run_id': 'old'},
                      'checkpoint_id': 'first', 'memory_id': 'a' * 32, 'epoch': 1,
                      'snapshot_ref': 'file://first.snapshot', 'committed': True, 'runtime_retired': True,
                      'file_ready': False, 'ram_released': False, 'holder': holder}
            record_path.write_text(json.dumps(record))
            (service / 'identity.json').write_text(json.dumps({'holder': holder}))
            (checkpoint / 'current-memory.json').write_text(json.dumps({key: record[key] for key in ('checkpoint_id', 'memory_id', 'epoch')}))
            (root / 'first.json').write_text(json.dumps({'snapshotRef': record['snapshot_ref']}))
            binary = root / 'sandbox-ctl'
            binary.write_text(r"""#!/usr/bin/env python3
import json,os,pathlib,signal,sys
root=pathlib.Path(os.environ['OUT']); mode=os.environ['CONTROL']; record=pathlib.Path(os.environ['RECORD'])
if sys.argv[1]=='exec':
    if not (root/'ready').exists(): sys.exit(1)
    print('{"counter": 1, "hash": "fixture"}'); sys.exit(0)
count=root/'attempts'; n=int(count.read_text())+1 if count.exists() else 1; count.write_text(str(n))
if n==1 or mode=='always-full':
    if mode=='dirty-run': (pathlib.Path(os.environ['RUN_ROOT'])/'path').symlink_to('/nonexistent')
    data=json.loads(record.read_text())
    if mode=='settled': data['file_ready']=True
    if mode=='changed-producer': data['producer']['run_id']='replacement'
    if mode=='changed-start': data['holder']['start_time']+=1
    if mode=='bad-nonce': pathlib.Path(str(record)+'.ram.lock').write_bytes(b'x'*32)
    record.write_text(json.dumps(data))
    print('restore exited before readiness')
    message='permission denied' if mode=='other-error' else 'no space left on device'
    print('write '+os.environ['CP_DIR']+'/.owner-123: '+message)
    if mode=='extra-error': print('unexpected failure')
    sys.exit(1)
if mode=='ready-settled':
    data=json.loads(record.read_text()); data['ram_released']=True; record.write_text(json.dumps(data))
(pathlib.Path(os.environ['RUN_ROOT'])/'path').mkdir()
(root/'ready').touch()
signal.pause()
""")
            binary.chmod(0o755)
            setup = r"""
set -euo pipefail
RUN_PIDS=(); SID=fixture; PATH_ID=path
WORK=$OUT; BIN=$OUT; BASE_ROOT=$OUT; FIXTURE_DIRECTORY=$OUT
e2e_fail() { echo "$*" >&2; exit 1; }
trap 'status=$?; for pid in "${RUN_PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null || :; done; for pid in "${RUN_PIDS[@]}"; do wait "$pid" 2>/dev/null || :; done; exit "$status"' EXIT
"""
            # Advance only this shell's clock after classification, without a
            # 30-second test sleep or a product clock hook.
            helpers = self.helpers
            if clock_jump:
                helpers = helpers.replace('owner_enospc() {', 'real_owner_enospc() {', 1)
                helpers += '\nowner_enospc() { real_owner_enospc "$@"; SECONDS=$((SECONDS + 31)); }\n'
            with socket.socket(socket.AF_UNIX) as sock:
                sock.bind(str(service / 'm.sock'))
                result = subprocess.run(['bash', '-c', setup + helpers + '\ncheck_pending_memory initial\nstart "$LABEL" path\n'],
                    env={**ENV, 'OUT': str(root), 'RUN_ROOT': str(runroot), 'CP_DIR': str(checkpoint),
                         'RECORD': str(record_path), 'CONTROL': mode, 'LABEL': label},
                    text=True, capture_output=True, timeout=15)
            attempts = int((root / 'attempts').read_text()) if (root / 'attempts').exists() else 0
            logs = sorted(path.name for path in root.glob('resumed*.log'))
            return result, attempts, logs

    def test_exact_enospc_retries_then_restores_while_pending(self):
        result, attempts, logs = self.run_control('once-full')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(attempts, 2)
        self.assertEqual(logs, ['resumed-attempt-1.log', 'resumed-attempt-2.log', 'resumed.log'])

    def test_other_errors_or_changed_proofs_do_not_retry(self):
        for mode in ('other-error', 'extra-error', 'dirty-run', 'settled', 'changed-producer', 'changed-start', 'bad-nonce'):
            with self.subTest(mode=mode):
                result, attempts, _ = self.run_control(mode)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(attempts, 1, result.stderr)

    def test_normal_starts_never_retry_enospc(self):
        for label in ('cold', 'next-resume', 'portable'):
            result, attempts, _ = self.run_control('once-full', label)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(attempts, 1, result.stderr)

    def test_attempts_and_total_deadline_are_bounded(self):
        result, attempts, _ = self.run_control('always-full')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(attempts, 8, result.stderr)
        result, attempts, _ = self.run_control('always-full', clock_jump=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(attempts, 1, result.stderr)

    def test_readiness_cannot_succeed_after_ram_settlement(self):
        result, attempts, _ = self.run_control('ready-settled')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(attempts, 2, result.stderr)


if __name__ == "__main__":
    unittest.main()
