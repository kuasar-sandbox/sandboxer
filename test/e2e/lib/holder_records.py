"""Read-only assertions for the unified content index; never a resource ledger."""
import hashlib
import json
import os
from pathlib import Path
import time


def read_capture(path):
    raw = json.loads(Path(path).read_text())
    assert raw['version'] == 1 and raw['origin']['kind'] == 'memfd', raw
    frozen = raw['origin']['descriptor']
    descriptor = frozen['descriptor']
    assert frozen['captured'] and raw['id'] == descriptor['memory_id'], raw
    # This projection keeps existing test reports readable. No RAM-release or
    # resource-settlement fact is inferred from completion or process absence.
    return dict(version=4, producer=frozen['capture']['run'],
                checkpoint_id=descriptor['checkpoint_id'], memory_id=raw['id'], epoch=1,
                host_operation_id=frozen['capture'].get('operation_id', ''),
                snapshot_ref=frozen['snapshot_ref'], sandbox_ref=frozen['sandbox_ref'],
                committed=True, runtime_retired=raw.get('execution_retired', False),
                file_ready=raw['complete'], deleted=raw.get('deleted', False),
                deleting=raw.get('deleting', False), payload_ref=raw.get('local_ref', ''),
                holder=(raw.get('provider') or {}).get('peer'), holder_cid=raw['owner'],
                runtime_cid=frozen.get('source_client_id', ''),
                provider=raw.get('provider'), save_error=raw.get('error', ''),
                capture_path=str(path), origin=raw['origin'],
                memory_version=raw.get('evidence') if frozen.get('versioned') else None,
                versions=raw.get('versions', []))


def captures(directory):
    result=[]
    for path in sorted((Path(directory)/'.holder').glob('*.json')):
        raw=json.loads(path.read_text())
        if raw.get('origin',{}).get('kind')=='memfd':result.append(read_capture(path))
    return result


def capture(directory, *, memory_id=None, checkpoint_id=None, snapshot_ref=None):
    rows=[r for r in captures(directory) if
          (memory_id is None or r['memory_id']==memory_id) and
          (checkpoint_id is None or r['checkpoint_id']==checkpoint_id) and
          (snapshot_ref is None or r['snapshot_ref']==snapshot_ref)]
    assert len(rows)==1, ('ambiguous or missing capture',rows,memory_id,checkpoint_id,snapshot_ref)
    return rows[0]


def alive(peer):
    assert peer and peer['boot_id'] and peer['pid']>0 and peer['start_time']>0, peer
    if Path('/proc/sys/kernel/random/boot_id').read_text().strip()!=peer['boot_id']:return False
    try:fields=Path(f"/proc/{peer['pid']}/stat").read_text().rsplit(')',1)[1].split()
    except FileNotFoundError:return False
    return fields[0] not in ('Z','X') and int(fields[19])==peer['start_time']


def wait_complete(directory, ids, timeout=60):
    deadline=time.monotonic()+timeout
    while True:
        records=[capture(directory,memory_id=mid) for mid in ids]
        if all(r['file_ready'] and not r['deleted'] for r in records):return records
        assert time.monotonic()<deadline, ('localization incomplete',records)
        time.sleep(.05)
