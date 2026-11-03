"""Run Raft election, failover, and quorum checks. Works with Python 3.10+ and Java 17+."""
import datetime
import random
import pathlib
import shutil
import socket
import subprocess
import sys
import time
import urllib.request

ROOT=pathlib.Path(__file__).resolve().parent
OUT=ROOT/'out'
EVIDENCE=ROOT/'evidence'
DATA=ROOT/'data'
PORTS={1:19101,2:19102,3:19103}
PEERS=','.join(f'{i}:{p}' for i,p in PORTS.items())
PROCS={}
EVENTS=[]

def note(msg):
    line=f'{datetime.datetime.now().isoformat(timespec="milliseconds")} {msg}'
    print(line,flush=True)
    EVENTS.append(line)

def status(i):
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{PORTS[i]}/status',timeout=1.0) as response:
            return response.read().decode()
    except Exception:
        return None

def leader(ids,timeout=20):
    end=time.monotonic()+timeout
    last={}
    while time.monotonic()<end:
        last={i:status(i) for i in ids}
        found=[i for i,s in last.items() if s and 'role=LEADER' in s]
        if len(found)==1:return found[0]
        for i in ids:
            if i in PROCS and PROCS[i][0].poll() is not None:
                raise RuntimeError(f'Node {i} exited early; see evidence/node{i}.log')
        time.sleep(.2)
    raise AssertionError(f'No unique leader among {ids}; statuses={last}')

def start(i,label=None):
    d=DATA/f'node{i}';d.mkdir(parents=True,exist_ok=True)
    f=open(EVIDENCE/(label or f'node{i}.log'),'w',encoding='utf-8')
    p=subprocess.Popen(['java','-cp',str(OUT),'RaftNode',str(i),str(PORTS[i]),PEERS,str(d)],stdout=f,stderr=subprocess.STDOUT)
    PROCS[i]=(p,f)
    note(f'STARTED_PROCESS node={i} pid={p.pid}')

def stop(i):
    p,_=PROCS[i]
    if p.poll() is None:
        if sys.platform == 'win32':
            subprocess.run(['taskkill','/PID',str(p.pid),'/T','/F'],capture_output=True)
        if p.poll() is None:p.kill()
    p.wait(timeout=8)
    note(f'STOPPED_PROCESS node={i} pid={p.pid} returncode={p.returncode}')

try:
    if not shutil.which('javac') or not shutil.which('java'):
        raise RuntimeError('Java JDK not found on PATH. Install JDK 17+ and reopen terminal.')
    OUT.mkdir(exist_ok=True);EVIDENCE.mkdir(exist_ok=True)
    # Use clean state so an earlier failed test cannot affect this run.
    if DATA.exists():shutil.rmtree(DATA)
    DATA.mkdir()
    # Fail fast if another process is listening on one of the dedicated ports.
    for i,port in PORTS.items():
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1',port))==0:
                raise RuntimeError(f'Port {port} is occupied. Close old Raft processes before running.')
    subprocess.run(['javac','-encoding','UTF-8','-d',str(OUT),str(ROOT/'src'/'RaftNode.java')],check=True)
    for i in PORTS:start(i)
    end=time.monotonic()+8
    while time.monotonic()<end and not all(status(i) for i in PORTS):
        for i,(p,_) in PROCS.items():
            if p.poll() is not None:raise RuntimeError(f'Node {i} failed to start; see evidence/node{i}.log')
        time.sleep(.15)
    if not all(status(i) for i in PORTS):raise RuntimeError('Nodes did not all start; inspect evidence/node*.log')
    old=leader([1,2,3]);note(f'PASS initial unique leader: node {old}')
    stop(old);note(f'Killed leader node {old}')
    alive=[i for i in PORTS if i!=old]
    new=leader(alive);note(f'PASS reelection: node {new}')
    other=next(i for i in alive if i!=new)
    stop(other);stop(new)
    start(new,'isolated.log')
    time.sleep(4)
    s=status(new)
    assert s and 'role=LEADER' not in s, f'Isolated node incorrectly became leader: {s}'
    note(f'PASS isolated node cannot become leader without quorum: {s}')
    note('ALL DEMONSTRATION ASSERTIONS PASSED')
except Exception as ex:
    note(f'FAIL {ex!r}')
    sys.exit(1)
finally:
    for p,f in PROCS.values():
        if p.poll() is None:
            if sys.platform == 'win32':
                subprocess.run(['taskkill','/PID',str(p.pid),'/T','/F'],capture_output=True)
            if p.poll() is None:p.kill()
        try:p.wait(timeout=8)
        except subprocess.TimeoutExpired:note(f'WARNING: process {p.pid} did not exit')
        f.close()
    EVIDENCE.mkdir(exist_ok=True)
    (EVIDENCE/'demo-results.txt').write_text('\n'.join(EVENTS)+'\n',encoding='utf-8')
