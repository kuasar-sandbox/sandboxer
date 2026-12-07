#!/usr/bin/env python3
"""Supplement snapshot.live-publish.sh with actual slow/full receiving storage.

Run as root in the same prepared Workbench after that case passes. Requires
libfuse3 development headers, gcc, /dev/fuse and mount privilege. Arguments:
  CASE_SOURCE PRIOR_CASE_WORK PREPARED_BIN NEW_WORK OUTPUT
It reuses the frozen A input and key, never changes the prepared tree, and
unmounts both its FUSE mounts and its dedicated 256 MiB tmpfs on exit.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def main():
    case, prior, binary, work, out = map(Path, sys.argv[1:])
    work.mkdir(parents=True, exist_ok=False)
    out.mkdir(parents=True, exist_ok=False)
    (work/'base').mkdir()
    (work/'fixture').symlink_to(prior/'fixture', target_is_directory=True)
    helper = work/'live-sink-fault'
    flags = subprocess.check_output(['pkg-config', '--cflags', '--libs', 'fuse3'], text=True).split()
    subprocess.run(['gcc', '-O2', '-Wall', str(Path(__file__).with_name('live_sink_fault.c')), '-o', str(helper), *flags], check=True)
    # Reuse the actual case's CLI, readiness, publication and timing helpers.
    code = case.read_text().split("<<'PY'\n", 1)[1].split('\ntry:\n    original,', 1)[0]
    root = json.loads((prior/'cold.json').read_text())['boot']['root']['base']
    sys.argv = [str(case), str(work), str(out), str(binary), root, 'unused-bind-helper']
    scope = {'__name__': '__live_pressure__'}
    exec(compile(code, str(case), 'exec'), scope)
    scope['keyfile'].write_bytes((prior/'manifest.json').read_bytes())
    source = str(prior/'base/cascade-A/checkpoint/cascade-A.sandbox')
    flags = ['--json', '--manifest-config', str(scope['keyfile']), '--ref-location', 'fixture=file://'+str(prior/'fixture')]
    report = json.loads(scope['command']('pressure-dry', ['publish', '--live=dry-run', *flags, source]))
    publisher, _, _, endpoint = scope['publication'](source, 'pressure-source', 'tcp', report)
    try:
        scenarios = [(mode, scenario, delay, full) for mode in ['local', 'bundle']
                     for scenario, delay, full in [('baseline', 0, False), ('slow', 20000, False), ('full', 0, True)]]
        for mode, scenario, delay, full in scenarios:
            label = 'pressure-'+mode+'-'+scenario
            mount = work/'base'/label/'checkpoint'/'.live'
            backing = work/('backing-'+mode+'-'+scenario)
            mount.mkdir(parents=True, mode=0o700); backing.mkdir(mode=0o700)
            if full:
                subprocess.run(['mount', '-t', 'tmpfs', '-o', 'size=256m,mode=0700', 'tmpfs', str(backing)], check=True)
            faultlog = out/(label+'-filesystem.log')
            receiver = None
            with faultlog.open('wb') as log:
                fs = subprocess.Popen([str(helper), str(backing), str(mount), str(delay), str(int(full))], stdout=log, stderr=log)
            try:
                deadline = time.monotonic()+10
                while not os.path.ismount(mount):
                    if fs.poll() is not None or time.monotonic()>deadline:
                        raise RuntimeError(faultlog.read_text())
                    time.sleep(.02)
                begin = time.monotonic()
                receiver, _ = scope['start'](label, 'E', report['sandboxRef'], mode, endpoint)
                scope['disk_latency'](label, label)
                record = mount/'bindings.json'
                if full:
                    deadline = time.monotonic()+30
                    while True:
                        entries = list(json.loads(record.read_text())['entries'].values())
                        failures = [e for e in entries if 'no space left' in e.get('error', '')]
                        if failures:
                            assert all(not e.get('received') and e['attempts']<=3 for e in failures), failures
                            assert 'actual backing pwrite ENOSPC:' in faultlog.read_text(), 'did not reach real carrier write ENOSPC'
                            scope['event'](label+'.bounded-failure', failures=[{'attempts': e['attempts'], 'bytes': e['bytes'], 'error': e['error']} for e in failures])
                            # New cold random reads must still use the source.
                            scope['disk_latency'](label, label+'-after-ENOSPC')
                            break
                        if time.monotonic()>deadline:
                            raise TimeoutError('real ENOSPC was not diagnosed')
                        time.sleep(.05)
                else:
                    if delay:
                        entries = list(json.loads(record.read_text())['entries'].values())
                        assert any(not e.get('received') for e in entries), 'foreground waited for all receive writes'
                    scope['completed'](label, report['liveRefs'], mode, timeout=180)
                    if delay:
                        assert 'delayed carrier writes=' in faultlog.read_text(), 'no delayed carrier writes observed'
                    scope['event'](label+'.elapsed', seconds=time.monotonic()-begin)
            finally:
                if receiver is not None:
                    scope['stop'](receiver)
                if os.path.ismount(mount):
                    subprocess.run(['umount', str(mount)], check=True)
                fs.wait(timeout=10)
                if full:
                    subprocess.run(['umount', str(backing)], check=True)
        scope['event']('pressure.complete')
    finally:
        for proc in reversed(scope['processes']):
            if proc.poll() is None:
                scope['stop'](proc)
        scope['control'].cleanup()


if __name__ == '__main__':
    main()
