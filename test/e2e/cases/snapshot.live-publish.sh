#!/usr/bin/env bash
# e2e-requires: ["docker","kvm","userfaultfd"]
# Real CLI publication and VM cold/restore paths, all three transports, both
# Live receive formats, capture of inherited Live layers, and offline reopen.
set -euo pipefail
umask 077
source "${E2E_LIB:?}/common.sh"
source "$E2E_LIB/sandboxer/tarstream.sh"
require_root
require_kvm
for command in docker python3 timeout truncate mkfs.ext4; do require_command "$command"; done
for binary in sandbox-ctl flatten-ctl cloud-hypervisor; do require_binary "$binary"; done
mkdir -p "$WORK/fixture" "$WORK/run" "$WORK/base" "$OUT"
docker save "$E2E_IMAGE" | "$BIN/flatten-ctl" export --output "$WORK/fixture/root.img" --no-progress
ROOT_REF="$(plaintext_tarstream_ref "$WORK/fixture/root.img")"
ROOT_REF="file://root.img@digest:${ROOT_REF##*@digest:}@location:fixture"
truncate -s 128M "$WORK/seed.ext4"
mkfs.ext4 -q -F -O ^has_journal "$WORK/seed.ext4"
python3 - "$WORK" "$OUT" "$BIN" "$ROOT_REF" "${LIVE_BIND_BIN:?}" <<'PY'
import hashlib, json, os, pathlib, secrets, selectors, signal, socket, subprocess, sys, tempfile, threading, time
work, out, binary = map(pathlib.Path, sys.argv[1:4])
ctl = str(binary/'sandbox-ctl')
bind_helper=sys.argv[5]
control = tempfile.TemporaryDirectory(prefix='live-e2e-')
runroot, baseroot = pathlib.Path(control.name)/'run', work/'base'
runroot.mkdir()
keyfile = work/'manifest.json'
keyfile.write_text(json.dumps({'manifest': {'key': secrets.token_hex(32)}, 'crypto': {'chunk': 'aes', 'manifest': 'aes', 'local': 'off', 'ref': 'auto'}}))
common = {'resources': {'capacity': {'cpu':1,'memory':'512MiB'}, 'allocatable': {'cpu':1,'memory':'512MiB'}},
          'boot': {'kernel':'file://'+str(binary/'vmlinux'), 'runtime':'file://'+str(binary/'sandbox-runtime.bundle')}}
restore = work/'restore.json'; restore.write_text(json.dumps(common))
cold = json.loads(json.dumps(common))
cold['boot']['root'] = {'base':sys.argv[4], 'overlay':{'diff_template':'file://'+str(work/'seed.ext4')}}
program = '''import hashlib,json,os,time
memory=bytearray(os.urandom(16*1024*1024))
expected=hashlib.sha256(memory).hexdigest()
if not os.path.exists('/cold.bin'):
    with open('/cold.bin','wb') as f: f.write(os.urandom(8*1024*1024))
with open('/cold.bin','rb') as f: disk=hashlib.sha256(f.read()).hexdigest()
counter=0
while True:
    actual=hashlib.sha256(memory).hexdigest()
    assert actual==expected
    counter+=1
    with open('/live-status.tmp','w') as f: json.dump({'memory':actual,'disk':disk,'counter':counter},f)
    os.replace('/live-status.tmp','/live-status')
    time.sleep(.2)
'''
cold['launch']={'exec':'/usr/bin/env','args':['python3','-u','-c',program],'restart':'never'}
coldfile=work/'cold.json'; coldfile.write_text(json.dumps(cold))
processes=[]
events=[]
def event(label, **values):
    events.append(dict(label=label,monotonic=time.monotonic(),**values))
    (out/'timings.json').write_text(json.dumps(events,indent=2))
def command(label, args, timeout=90):
    with (out/(label+'.stderr')).open('wb') as err:
        result=subprocess.run([ctl,*args],stdout=subprocess.PIPE,stderr=err,timeout=timeout)
    (out/(label+'.stdout')).write_bytes(result.stdout)
    if result.returncode: raise RuntimeError(f'{label}: exit={result.returncode}: '+(out/(label+'.stderr')).read_text()[-6000:])
    return result.stdout
def guest(path, *args, timeout=8):
    return subprocess.run([ctl,'exec','--path-id',path,'--run-root',str(runroot),'--',*args],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,timeout=timeout)
def start(label, role, source, mode, livefrom=None, fd=None, live_refs=None):
    if live_refs is not None:
        prestart_holder(label, mode, livefrom, fd, live_refs)
        livefrom=None;fd=None
    args=[ctl,'run','--sandbox-id',label,'--path-id',label,'--run-root',str(runroot),'--base-root',str(baseroot),
          '--ch-binary',str(binary/'cloud-hypervisor'),'--manifest-config',str(keyfile),'--ref-location','fixture=file://'+str(work/'fixture'),
          '--enable-checkpoint','--console=off']
    # A run with a prestarted Holder reuses its pending or completed content.
    # Only the legacy automatic Bundle case still supplies the old option.
    if livefrom and mode=='bundle': args+=['--checkpoint-mode=bundle']
    if role=='initial': args+=['--config',str(coldfile)]
    else: args+=['--config',str(restore),'--from' if role=='E' else '--restore',source]
    if livefrom: args+=['--live-from',livefrom]
    with (out/(label+'.log')).open('wb') as log:
        proc=subprocess.Popen(args,stdout=log,stderr=log,stdin=subprocess.DEVNULL,pass_fds=() if fd is None else (fd,))
    processes.append(proc);event(label+'.start',pid=proc.pid)
    deadline=time.monotonic()+60
    while time.monotonic()<deadline:
        if proc.poll() is not None: raise RuntimeError(label+' exited before readiness: '+(out/(label+'.log')).read_text()[-8000:])
        result=guest(label,'/bin/cat','/live-status')
        if result.returncode==0:
            status=json.loads(result.stdout);event(label+'.guest-ready',**status);return proc,status
        time.sleep(.1)
    raise TimeoutError(label+' Guest readiness')
def capture(label, path, memory, resume=False):
    event(label+'.freeze-start')
    args=['checkpoint','create','--path-id',path,'--run-root',str(runroot),'--checkpoint',label,'--snapshot='+str(memory).lower(),'--json']
    if resume: args+=['--resume']
    report=json.loads(command(label,args));event(label+'.freeze-return',report=report)
    role='snapshotRef' if memory else 'sandboxRef'
    raw=report[role]; assert raw.startswith('file://') and '@digest:' in raw and '@manifest:' not in raw,report
    return str(baseroot/path/'checkpoint'/raw[7:].split('@',1)[0])
def publication(source, label, transport, expected, disk=None):
    peer=None; connection=None
    if transport=='uds': endpoint='uds:'+str(pathlib.Path(control.name)/(label+'.sock'))
    elif transport=='tcp':
        with socket.socket() as reserve: reserve.bind(('127.0.0.1',0));port=reserve.getsockname()[1]
        endpoint=f'tcp:127.0.0.1:{port}'
    else:
        connection,peer=socket.socketpair();endpoint='fd:'+str(connection.fileno())
    args=[ctl,'publish','--live='+endpoint,'--json','--manifest-config',str(keyfile),'--ref-location','fixture=file://'+str(work/'fixture'),source]
    if disk: args[-1:-1]=['--disk',disk]
    with (out/(label+'.log')).open('wb') as log:
        proc=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=log,pass_fds=() if connection is None else (connection.fileno(),))
    processes.append(proc)
    if connection: connection.close()
    event(label+'.publish-start',pid=proc.pid)
    select=selectors.DefaultSelector();select.register(proc.stdout,selectors.EVENT_READ)
    data=b'';deadline=time.monotonic()+30
    while b'\n' not in data:
        if time.monotonic()>deadline: raise TimeoutError(label+' ready output')
        if not select.select(.1): continue
        chunk=os.read(proc.stdout.fileno(),65536)
        if not chunk: raise RuntimeError(label+' failed before ready: '+(out/(label+'.log')).read_text()[-6000:])
        data+=chunk
        assert len(data)<=1024*1024,'unbounded ready'
    select.close()
    report=json.loads(data);assert report==expected,(label,report,expected)
    assert report['live'] and report['refs'] and report['liveRefs']
    event(label+'.publish-ready',live_layers=len(report['liveRefs']))
    (out/(label+'.json')).write_bytes(data)
    return proc,report,peer,endpoint
def prestart_holder(label, mode, endpoint, fd, refs):
    directory=baseroot/label/'checkpoint';directory.mkdir(parents=True,exist_ok=True)
    # Keep an old launcher in the FD matrix to check upgrade compatibility.
    mode_arg='--checkpoint-mode' if fd is not None else '--mode'
    args=[ctl,'holder','--checkpoint-dir',str(directory),mode_arg,mode,'--manifest-config',str(keyfile),'--live-from',endpoint,'--json']
    if fd is not None and mode=='local':
        # A transitional launcher may pass both spellings with the same value.
        args+=['--mode',mode]
    for ref in refs:args+=['--live-ref',ref]
    with (out/(label+'.holder.log')).open('wb') as log:
        proc=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=log,pass_fds=() if fd is None else (fd,))
    processes.append(proc)
    select=selectors.DefaultSelector();select.register(proc.stdout,selectors.EVENT_READ)
    data=b'';deadline=time.monotonic()+30
    while b'\n' not in data:
        if time.monotonic()>deadline:raise TimeoutError(label+' holder ready')
        if not select.select(.1):continue
        chunk=os.read(proc.stdout.fileno(),65536)
        if not chunk:raise RuntimeError(label+' holder failed: '+(out/(label+'.holder.log')).read_text()[-6000:])
        data+=chunk;assert len(data)<=65536
    select.close()
    ready=json.loads(data.split(b'\n',1)[0]);assert ready['event']=='ready' and ready['checkpoint_dir']==str(directory)
    event(label+'.holder-ready',pid=proc.pid,pending=ready['pending'])
def live_records(directory):
    return [r for p in (directory/'.holder').glob('*.json') if (r:=json.loads(p.read_text())).get('origin',{}).get('kind')=='live']
def completed(label, expected, mode, timeout=90):
    directory=baseroot/label/'checkpoint'
    deadline=time.monotonic()+timeout
    entries=[]
    while time.monotonic()<deadline:
        entries=live_records(directory)
        errors=[e for e in entries if e.get('error')]
        assert not errors,(label,errors)
        if entries and {e['origin']['ref'] for e in entries}==set(expected) and all(e['complete'] for e in entries):
            for entry in entries:
                ref=entry['local_ref'];path=ref[7:].split('@',1)[0]
                assert (directory/path).is_file(),ref
                assert ('@manifest:' in ref)==(mode=='bundle'),(mode,ref)
                assert entry['provider']=={'ref':ref},entry
            event(label+'.all-local',layers=len(entries));return
        time.sleep(.05)
    # Keep diagnostics independent of the stalled provider and omit Live refs.
    found={e['origin']['ref'] for e in entries}
    pending=[(e['id'][:12],(e.get('metadata') or {}).get('role'),(e.get('metadata') or {}).get('size'))
             for e in entries if not e['complete']]
    raise TimeoutError(f'{label} incomplete Live closure after {timeout}s: expected={len(set(expected))} '
                       f'missing={len(set(expected)-found)} extra={len(found-set(expected))} pending(id,role,size)={pending}')
def stop(proc):
    if proc.poll() is None: proc.send_signal(signal.SIGTERM)
    try: proc.wait(timeout=30)
    except subprocess.TimeoutExpired: proc.kill();proc.wait();raise
def wait_exit(proc,label):
    code=proc.wait(timeout=60);event(label+'.process-exit',exit=code)
    if code: raise RuntimeError(label+' exit='+str(code))
def slow_proxy(endpoint, label, rate=2*1024*1024):
    listener=socket.socket();listener.bind(('127.0.0.1',0));listener.listen()
    stop_event=threading.Event();connections=[];counts={'up':0,'down':0}
    def relay(source,target,direction):
        try:
            while not stop_event.is_set():
                data=source.recv(16384)
                if not data: break
                if direction=='down': stop_event.wait(len(data)/rate)
                target.sendall(data);counts[direction]+=len(data)
        except OSError: pass
        finally:
            try: target.shutdown(socket.SHUT_WR)
            except OSError: pass
    def disconnect(conn):
        # close() alone can leave a peer waiting for EOF while the other
        # relay thread is blocked in recv() on the same socket.
        try: conn.shutdown(socket.SHUT_RDWR)
        except OSError: pass
        conn.close()
    relays=[]
    def accept():
        host,port=endpoint[4:].rsplit(':',1)
        while not stop_event.is_set():
            try: incoming,_=listener.accept()
            except OSError: return
            try: upstream=socket.create_connection((host,int(port)))
            except OSError:
                disconnect(incoming)
                return
            connections.extend([incoming,upstream])
            for a,b,d in [(incoming,upstream,'up'),(upstream,incoming,'down')]:
                worker=threading.Thread(target=relay,args=(a,b,d),daemon=True)
                worker.start()
                relays.append(worker)
    acceptor=threading.Thread(target=accept,daemon=True)
    acceptor.start()
    def close():
        if stop_event.is_set(): return
        stop_event.set()
        disconnect(listener)
        # Freeze the list before tearing down both directions of every pair.
        acceptor.join(timeout=5)
        for connection in connections: disconnect(connection)
        for worker in relays: worker.join(timeout=5)
        assert not acceptor.is_alive() and not any(t.is_alive() for t in relays), 'Live proxy did not stop'
        event(label+'.wire-bytes',**counts)
    return 'tcp:127.0.0.1:'+str(listener.getsockname()[1]),close
def disk_latency(path,label):
    code="""import json,os,time
fd=os.open('/source/payload.bin',os.O_RDONLY)
latencies=[]
for i in range(128):
    off=((i*7919)%32768)*4096
    os.posix_fadvise(fd,off,4096,os.POSIX_FADV_DONTNEED)
    begin=time.perf_counter_ns();data=os.pread(fd,4096,off);latencies.append((time.perf_counter_ns()-begin)/1e6)
    assert len(data)==4096
os.close(fd);latencies.sort()
print(json.dumps({'samples':len(latencies),'p50_ms':latencies[63],'p95_ms':latencies[121],'p99_ms':latencies[126],'max_ms':latencies[-1]}))
"""
    # This measures 128 sequential cold reads over a deliberately throttled
    # connection; its total budget is distinct from one readiness probe.
    result=guest(path,'python3','-c',code,timeout=90)
    assert result.returncode==0,(label,result.stdout)
    event(label+'.foreground-latency',**json.loads(result.stdout))
try:
    original,baseline=start('publisher','initial','', 'local')
    e=capture('frozen-E','publisher',False,True)
    s=capture('frozen-S','publisher',True)
    wait_exit(original,'publisher')
    for role,source in [('E',e),('S',s)]:
        expected=json.loads(command('dry-'+role,['publish','--live=dry-run','--json','--manifest-config',str(keyfile),'--ref-location','fixture=file://'+str(work/'fixture'),source]))
        for mode in ['local','bundle']:
            for transport in ['uds','tcp','fd']:
                label=f'live-{role}-{mode}-{transport}'
                publisher,report,peer,endpoint=publication(source,label+'-service',transport,expected)
                ref=report['sandboxRef' if role=='E' else 'snapshotRef']
                try:
                    receiver,status=start(label,role,ref,mode,endpoint if peer is None else 'fd:'+str(peer.fileno()),None if peer is None else peer.fileno(),None if transport=='uds' else report['liveRefs'])
                finally:
                    if peer: peer.close()
                assert status['disk']==baseline['disk'],(label,status,baseline)
                if role=='S': assert status['memory']==baseline['memory'],(label,status,baseline)
                completed(label,report['liveRefs'],mode)
                # Physically close the original endpoint before new cold reads
                # and before retaining/reopening this instance's checkpoint.
                stop(publisher)
                result=guest(label,'python3','-c',"import hashlib;print(hashlib.sha256(open('/cold.bin','rb').read()).hexdigest())")
                assert result.returncode==0 and result.stdout.strip().decode()==baseline['disk'],(label,result.stdout)
                saved=capture(label+'-saved',label,role=='S')
                wait_exit(receiver,label)
                offline=label+'-offline'
                reopened,status=start(offline,role,saved,mode)
                assert status['disk']==baseline['disk']
                if role=='S': assert status['memory']==baseline['memory']
                stop(reopened)
    # One real SDK/ctl bind per transport, then memory=false retirement while
    # a different source still receives through a deliberately slow link.
    seedtree=work/'disk-seed';seedtree.mkdir()
    payload_hash=hashlib.sha256()
    with (seedtree/'payload.bin').open('wb') as seedfile:
        for _ in range(4):
            payload=os.urandom(32*1024*1024);seedfile.write(payload);payload_hash.update(payload)
    digest=payload_hash.hexdigest();del payload
    seed=work/'data.ext4'
    subprocess.run(['truncate','-s','256M',str(seed)],check=True)
    subprocess.run(['mkfs.ext4','-q','-F','-O','^has_journal','-d',str(seedtree),str(seed)],check=True)
    cold['boot']['disks']=[{'name':'source','diff_template':'file://'+str(seed)}]+[{'name':name,'slot':{}} for name in ['uds','tcp','fd']]
    cold['mounts']=[{'type':'disk','source':name,'target':'/'+name} for name in ['source','uds','tcp','fd']]
    coldfile.write_text(json.dumps(cold))
    a,_=start('cascade-A','initial','','local')
    disk_latency('cascade-A','baseline')
    ae=capture('cascade-A-frozen','cascade-A',False);wait_exit(a,'cascade-A')
    flags=['--json','--manifest-config',str(keyfile),'--ref-location','fixture=file://'+str(work/'fixture')]
    expected=json.loads(command('cascade-A-dry',['publish','--live=dry-run',*flags,ae]))
    ap,ar,_,endpoint=publication(ae,'cascade-A-service','tcp',expected)
    routed,close_proxy=slow_proxy(endpoint,'cascade-A-slow')
    try:
        b,_=start('cascade-B','E',ar['sandboxRef'],'bundle',routed,live_refs=ar['liveRefs'])
        disk_latency('cascade-B','slow-source-with-background')
        diskreport=json.loads(command('cascade-disk-dry',['publish','--disk','source','--live=dry-run',*flags,ae]))
        diskservices=[]
        for transport in ['uds','tcp','fd']:
            server,report,peer,endpoint=publication(ae,'bind-'+transport,transport,diskreport,'source')
            diskservices.append(server)
            request={'slot_name':transport,'disk':report['disk'],'attempt_id':secrets.token_hex(16),'live_from':[{'endpoint':endpoint} if peer is None else {'fd_index':0}]}
            requestfile=work/('bind-'+transport+'.json');requestfile.write_text(json.dumps(request))
            args=[bind_helper,'--ctl',str(runroot/'cascade-B'/'ctl.sock'),'--request',str(requestfile)]
            if peer: args+=['--fds',str(peer.fileno())]
            with (out/('bind-'+transport+'.stderr')).open('wb') as log:
                result=subprocess.run(args,stdout=log,stderr=log,pass_fds=() if peer is None else (peer.fileno(),),timeout=40)
            if peer: peer.close()
            assert result.returncode==0,(transport,(out/('bind-'+transport+'.stderr')).read_text())
            # The same intent must acknowledge its one installed writer even
            # when the control client retries without the original FD.
            if transport!='fd': subprocess.run(args,check=True,timeout=40)
        pending=live_records(baseroot/'cascade-B'/'checkpoint')
        assert any(not e['complete'] for e in pending),'slow fixture completed before retirement'
        be=capture('cascade-B-frozen','cascade-B',False)
        wait_exit(b,'cascade-B-independent-retirement')
        assert any(not e['complete'] and e.get('provider',{}).get('peer') for e in live_records(baseroot/'cascade-B'/'checkpoint')),'pending holder disappeared with VM'
        bexpected=json.loads(command('cascade-B-dry',['publish','--live=dry-run',*flags,be]))
        bp,br,_,endpoint=publication(be,'cascade-B-service','uds',bexpected)
        c,status=start('cascade-C','E',br['sandboxRef'],'local',endpoint,live_refs=br['liveRefs'])
        # B's complete receive and C's independent receive both traverse the
        # 2 MiB/s link before B switches locally (roughly 2 x 128 MiB).
        completed('cascade-B',ar['liveRefs'],'bundle',timeout=180)
        deadline=time.monotonic()+90
        while True:
            imports=json.loads((baseroot/'cascade-B'/'checkpoint'/'.live'/'imports.json').read_text())
            bound=[live_records(pathlib.Path(item['directory'])) for item in imports.values()]
            if bound and all(record and all(e['complete'] for e in record) for record in bound): break
            if time.monotonic()>deadline: raise TimeoutError('bound disk receive closure')
            time.sleep(.05)
        # Reusing the explicit Bundle Holder above does not change the
        # instance default for separate automatic BindDisk imports.
        for record in bound:
            for entry in record:
                assert '@digest:' in entry['local_ref'] and '@manifest:' not in entry['local_ref'],entry
        for server in [ap,*diskservices]: stop(server)
        close_proxy()
        completed('cascade-C',br['liveRefs'],'local')
        stop(bp);wait_exit(b,'cascade-B')
        for mount in ['source','uds','tcp','fd']:
            begin=time.monotonic()
            result=guest('cascade-C','python3','-c',"import hashlib;print(hashlib.sha256(open('/"+mount+"/payload.bin','rb').read()).hexdigest())",timeout=60)
            assert result.returncode==0 and result.stdout.strip().decode()==digest,(mount,result.stdout)
            event('cascade-C.offline-cold-read',mount=mount,bytes=128*1024*1024,seconds=time.monotonic()-begin)
        ce=capture('cascade-C-frozen','cascade-C',False);wait_exit(c,'cascade-C')
        offline,_=start('cascade-offline','E',ce,'local')
        result=guest('cascade-offline','python3','-c',"import hashlib;print(hashlib.sha256(open('/fd/payload.bin','rb').read()).hexdigest())",timeout=60)
        assert result.returncode==0 and result.stdout.strip().decode()==digest
        stop(offline)
    finally: close_proxy()
    event('complete')
finally:
    for proc in reversed(processes):
        if proc.poll() is None:
            proc.terminate()
            try:proc.wait(timeout=5)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
    control.cleanup()
PY
echo "PASS snapshot.live-publish.sh"
