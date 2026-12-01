#!/usr/bin/env python3
import argparse
import csv
import datetime
import hashlib
import json
import math
import os
import random
import re
import shlex
import statistics
import subprocess
import sys
import time
import traceback
import uuid
import zipfile
from pathlib import Path
from config import BASE, IMAGE, OZONE, generate
from monitor import Monitor
from progress import Progress, duration
from threading import Thread

progress = Progress()

GIB = 2**30


def save(p, data):
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2)+"\n")
    tmp.replace(p)


def command(args, log, timeout=1800, check=True):
    args=list(map(str,args))
    with log.open("a") as f:
        print("$",shlex.join(args),file=f,flush=True)
        p=subprocess.run(args,stdout=subprocess.PIPE,stderr=f,text=True,timeout=timeout)
        f.write(p.stdout)
    if check and p.returncode:
        raise RuntimeError(f"Exit {p.returncode} running {shlex.join(args)}; see {log}")
    return p.stdout


def build_batch_jar(out, log):
    image = f"local/hob-batch-export:{uuid.uuid4().hex}"
    command(['docker', 'build', '-t', image, BASE/'batch'], log, timeout=1800)
    staged = out/'batch.jar.tmp'
    try:
        # The final scratch stage contains only the JAR. Never start the container.
        container = command(['docker', 'create', image, '/unused'], log).strip()
        try:
            command(['docker', 'cp', f'{container}:/batch.jar', staged], log)
            with zipfile.ZipFile(staged) as jar:
                jar.getinfo('local/bench/BatchLayout.class')
                if jar.testzip() is not None:
                    raise ValueError('Corrupt compiled batch JAR')
            staged.replace(out/'batch.jar')
        finally:
            command(['docker', 'rm', container], log)
    finally:
        staged.unlink(missing_ok=True)
        command(['docker', 'image', 'rm', image], log)


def overlap(intervals):
    active=peak=0
    for _,delta in sorted((t,d) for start,end in intervals if end>start for t,d in [(start,1),(end,-1)]):
        active+=delta
        peak=max(active,peak)
    return peak


def points(cfg, mode):
    if mode in ("batch","batch-smoke"):
        yield ("E",4096,4,0,2048 if mode=="batch" else 8)
        return
    if mode=="startup":
        yield ("startup",4096,1,0,1)
        return
    levels=cfg['clients'] if mode!='smoke' else [4]
    for n,size in cfg['A']:
        for w in levels:
            yield ('A',size,w,0,n)
    for initial in (cfg['B'] if mode!='smoke' else [max(cfg['B'])]):
        yield ('B',4096,4,initial,cfg['probe_files'])
    yield ('C',0,4,0,cfg['C'])
    for w in levels:
        yield ('D',cfg['D_MiB']*2**20,w,0,cfg['D_files'])


def scaled(point,mode):
    case,size,w,initial,n=point
    if mode in ('startup','main','batch','batch-smoke'): return point
    if case=='D': return case,(1 if mode=='smoke' else min(32,size//2**20))*2**20,w,0,n
    div=32 if mode=='pilot' else 1000000
    return case,size,w, (max(8,initial//div) if initial else 0), max(8,(n//div)//4*4)


class Member:
    def __init__(self,out,system,mode,root,device,seed,project):
        self.out,self.system,self.mode=out,system,mode
        self.root,self.device,self.seed=root,device,seed
        self.base=generate(out,system)
        self.path=self.base+"/runs/"+project
        self.compose=['docker','compose','-f',out/'compose.json','-p',project,'--profile',system]
        self.log=out/'commands.log'
        self.stats=[]
        self.mon=None

    def call(self,*args,**kwargs):
        return command(self.compose+list(args),self.log,**kwargs)

    def run(self,*args,role='client',**kwargs):
        return self.call('exec','-T',role,*args,**kwargs)

    def wait(self, label, fn):
        progress.begin(f"Waiting for {label} (5-minute readiness timeout)")
        deadline=time.monotonic()+300
        while time.monotonic()<deadline:
            try:
                if fn(): return
            except (RuntimeError,subprocess.TimeoutExpired): pass
            exited=self.call('ps','--all','--status','exited','--services',timeout=15).split()
            if exited:
                logs=self.call('logs','--no-color','--tail','80',*exited,timeout=20)
                reasons=[line for line in logs.splitlines() if 'Exception:' in line or 'FATAL' in line]
                reason=(reasons or ['See '+str(self.log)])[0][:400]
                raise RuntimeError(f"{', '.join(exited)} exited during {label}. {reason}")
            time.sleep(3)
        raise RuntimeError(f"Readiness timeout. See {self.log}")

    def start(self, warmup_files=8):
        roles=['client','dn1','dn2','dn3']+(['nn'] if self.system=='hdfs' else ['om','scm'])
        progress.begin("Starting storage containers")
        self.call('up','-d',*roles)
        if self.system=='hdfs':
            self.wait("three HDFS DataNodes", lambda:'Live datanodes (3)' in self.run('hdfs','dfsadmin','-report',timeout=25))
            progress.begin('Waiting for NameNode safe mode to end (3-minute timeout)')
            self.run('hdfs','dfsadmin','-safemode','wait',timeout=180)
        else:
            self.wait('three healthy Ozone DataNodes',lambda:len(json.loads(self.run('ozone','admin','datanode','list','--node-state','HEALTHY','--operational-state','IN_SERVICE','--json',role='scm',timeout=25)))==3)
            self.wait('Ozone Manager',lambda: self.run('ozone','sh','volume','list',role='om',timeout=25) is not None)
            progress.begin('Creating Ozone volume and FSO bucket')
            self.run('ozone','sh','volume','create','/benchvol',role='om')
            self.run('ozone','sh','bucket','create','--layout','FILE_SYSTEM_OPTIMIZED','/benchvol/benchbucket',role='om')
            info=self.run('ozone','sh','bucket','info','/benchvol/benchbucket',role='om')
            if 'FILE_SYSTEM_OPTIMIZED' not in info: raise ValueError("FSO layout missing")
        progress.begin('Preparing namespace and starting YARN')
        self.run('hadoop','fs','-mkdir','-p',self.path,self.base+'/history/intermediate',self.base+'/history/done')
        self.call('up','-d','rm','nm','history')
        self.wait('YARN NodeManager',lambda:'RUNNING' in self.run('yarn','node','-list',timeout=25))
        if self.mode=='startup':
            self.wait('YARN job history server',lambda: bool(self.run(
                'curl','-fsS','http://history:19888/ws/v1/history/info',timeout=15)))
        ids=self.call('ps','-q').split()
        containers=json.loads(command(['docker','inspect',*ids],self.log))
        save(self.out/'containers.json',containers)
        self.mon=Monitor(self.out,self.root,containers,self.device)
        self.run('bash','-ec','java -version; hadoop version; sha256sum /bench-tests.jar /opt/hadoop/share/hadoop/common/lib/bench*.jar')
        self.phase('warmup','create',self.path+'/warm',warmup_files,4096,1,False)
        self.phase('warm-read','read',self.path+'/warm',warmup_files,4096,1,False)
        self.validate(self.path+'/warm','pa',warmup_files,4096)

    def timed(self,label,fn,measured=True,detail='',joblog=None):
        idle={'main':60,'pilot':5,'smoke':1}[self.mode] if measured else 0
        if idle: progress.begin(f'{label} baseline ({idle}s)')
        self.mon.phase=label+'/idle'
        time.sleep(idle)
        progress.begin(f'{label} {detail}',joblog)
        self.mon.phase=label
        start=self.mon.sample()
        value=fn()
        end=self.mon.sample()
        if idle: progress.begin(f'{label} finished; recording {idle}s of background activity')
        self.mon.phase=label+'/tail'
        time.sleep(idle)
        self.mon.phase='setup'
        if self.mon.error: raise RuntimeError(self.mon.error)
        save(self.out/(label+'-bounds.json'),dict(start=start,end=end))
        return value,(end['ns']-start['ns'])/1e9

    def phase(self,label,op,path,n,size,w,measured=True,prefix='p'):
        events=label+'-events'
        _,wall=self.timed(label,lambda:self.run('hadoop','local.bench.FsPhase',path,op,prefix,n,size,w,self.seed,'/results/'+events,
                                                timeout=86400),measured,f'({n} files, {w} workers)',self.out/events)
        rows=[]
        for file in (self.out/events).glob('*.csv'):
            with file.open() as f: rows.extend(csv.DictReader(f))
        if len(rows)!=n or {int(r['index']) for r in rows}!=set(range(n)) or any(r['success']!='true' for r in rows):
            raise ValueError("incomplete event stream")
        intervals=[(int(r['start_ns']),int(r['end_ns'])) for r in rows]
        elapsed=(max(b for a,b in intervals)-min(a for a,b in intervals))/1e9
        lat=sorted(int(r['latency_ns'])/1e6 for r in rows)
        if measured:
            self.stats.append(dict(label=label,wall=wall,seconds=elapsed,files_s=n/elapsed,
                p50_ms=statistics.median(lat),p95_ms=lat[math.ceil(.95*n)-1],target=w,
                observed=overlap(intervals),count=n,logical_bytes=n*size if op in ('read','create') else 0))

    def validate(self,path,prefix,n,size,mode='common',extra=0):
        progress.begin(f'Validating {n+extra} files in {path.rsplit(chr(47),1)[-1]}')
        self.mon.phase='validation'
        self.run('hadoop','local.bench.Validate',path,mode,prefix,n,size,self.seed,extra,timeout=86400)

    def job(self,label,tool,args,w,n,size,measured=True):
        # JobClient reports submitted ID and final completion in its job history.
        name='org.apache.hadoop.'+('fs.TestDFSIO' if tool=='dfsio' else 'hdfs.NNBench')
        joblog=self.out/(label+'-job.log')
        def submit():
            self.call('exec','-T','-e','HADOOP_CLASSPATH=/bench-tests.jar','client','bash','-ec',
                'cd /tmp; exec hadoop "$@" >"/results/$0-job.log" 2>&1',label,name,
                '-Dmapreduce.job.running.map.limit='+str(w),*args,timeout=86400)
        _,wall=self.timed(label,submit,measured,f'({n} files, target {w} maps); log {joblog.name}',joblog)
        ids=re.findall(r'job_\d+_\d+',joblog.read_text())
        if not ids: raise RuntimeError("missing job ID")
        url='http://history:19888/ws/v1/history/mapreduce/jobs/'+ids[-1]
        def fetch():
            raw=self.run('curl','-fsS',url+'/tasks?type=m',timeout=15)
            return (json.loads(raw).get('tasks') or {}).get('task',[])
        self.wait('map task history',lambda: bool(fetch()))
        tasks=fetch()
        save(self.out/(label+'-maps.json'),tasks)
        if len(tasks)!=(n if tool=='dfsio' else 4) or any(t['state']!='SUCCEEDED' for t in tasks):
            raise ValueError('invalid map history')
        attempts=[]
        for task in tasks:
            task_url=url+'/tasks/'+task['id']+'/attempts'
            attempts.extend(json.loads(self.run('curl','-fsS',task_url))['taskAttempts']['taskAttempt'])
        save(self.out/(label+'-attempts.json'),attempts)
        if len(attempts)!=len(tasks) or any(t['state']!='SUCCEEDED' for t in attempts):
            raise ValueError('failed or retried map attempt')
        if tool=='dfsio':
            result=(self.out/(label+'.txt')).read_text()
            files=re.search(r'Number of files:\s*(\d+)',result)
            transferred=re.search(r'Total MBytes processed:\s*([0-9.]+)',result)
            if not files or int(files[1])!=n or not transferred or float(transferred[1])!=n*size/2**20:
                raise ValueError('TestDFSIO reported an incomplete transfer')
        if tool=='nn':
            text=joblog.read_text()
            count=re.search(r'Successful file operations:\s*(\d+)',text)
            errors=re.search(r'# exceptions:\s*(\d+)',text)
            if not count or int(count[1])!=n or not errors or int(errors[1]):
                raise ValueError('NNBench skipped or retried operations')
        history=json.loads(self.run('curl','-fsS',url))['job']
        save(self.out/(label+'-history.json'),history)
        elapsed=(history['finishTime']-history['submitTime'])/1000
        if measured:
            self.stats.append(dict(label=label,seconds=elapsed,wall=wall,files_s=n/elapsed,
                mib_s=n*size/2**20/elapsed,logical_bytes=n*size,count=n,target=w,
                observed=overlap([(t['startTime'],t['finishTime']) for t in attempts])))

    def work(self,point):
        case,size,w,initial,n=point
        p=self.path+'/data'
        if case in ('A','B','C'):
            if initial:
                self.phase('preload','create',p,initial,0,w,False,prefix='e')
                self.validate(p,'ea',initial,0)
            self.phase('create','create',p,n,size,w)
            self.phase('open','open',p,n,size,w)
            self.validate(p,'pa',n,size,extra=initial)
            if case=='A':
                self.run('hadoop','fs','-rm','-r','-skipTrash',p)
                self.phase('rebuild','create',p,n,size,w,False)
                self.phase('read','read',p,n,size,w)
                self.validate(p,'pa',n,size)
            if case=='C':
                self.phase('rename','rename',p,n,0,w)
                self.validate(p,'pb',n,0)
                self.phase('delete','delete',p,n,0,w)
                self.validate(p,'pb',0,0)
                for label,op in [('nn-create','create_write'),('nn-open','open_read'),('nn-rename','rename'),
                                 ('nn-prepare','create_write'),('nn-delete','delete')]:
                    self.job(label,'nn',['-operation',op,'-maps',4,'-reduces',1,'-numberOfFiles',n//4,
                        '-baseDir',p+'/nn','-blockSize',134217728,'-bytesPerChecksum',512,
                        '-replicationFactorPerFile',3,'-bytesToWrite',0],4,n,0,label!='nn-prepare')
                    listing=self.run('hadoop','fs','-ls',p+'/nn/data')
                    actual={line.split()[-1].split('/')[-1] for line in listing.splitlines() if line.startswith('-')}
                    expected={f"file_{i}{'_r_' if op=='rename' else '_'}{j}" for i in range(4) for j in range(n//4)}
                    if actual!=(set() if op=='delete' else expected): raise ValueError("NNBench names mismatch")
                    if any(int(line.split()[4]) for line in listing.splitlines() if line.startswith('-')):
                        raise ValueError("NNBench size mismatch")
        else:
            for label,op in [('write','write'),('first-read','read'),('repeat-read','read')]:
                self.job(label,'dfsio',['-Dtest.build.data='+p,'-'+op,'-nrFiles',n,'-size',str(size)+'B',
                        '-bufferSize',1000000,'-resFile','/results/'+label+'.txt'],w,n,size)
            self.validate(p+'/io_data','',n,size,'dfsio')
            if self.system=='hdfs':
                fsck=self.run('hdfs','fsck',p.removeprefix('hdfs://nn:8020')+'/io_data','-files','-blocks','-locations')
                replicas=re.findall(r'Live_repl=(\d+)',fsck)
                if not replicas or set(replicas)!={'3'}: raise ValueError("HDFS replica validation failed")
            else:
                for i in range(n):
                    raw=self.run('ozone','sh','key','info',p.replace('ofs://om:9862','')+'/io_data/test_io_'+str(i),role='om')
                    if 'RATIS' not in raw or not re.search(r'"(?:replicationFactor|factor)"\s*:\s*(?:"THREE"|3)',raw):
                        raise ValueError("Ozone key replication validation failed")


def free(root):
    v=os.statvfs(root)
    return v.f_bavail*v.f_frsize


def resources(out,stats):
    with (out/'samples.jsonl').open() as f: samples=[json.loads(line) for line in f]
    physical=json.loads((out.parent/'disk.json').read_text())['device_number']
    storage_names={'nn','om','scm','dn1','dn2','dn3'}
    def totals(s,names):
        roles=[s['roles'][name] for name in names]
        cpu=sum(r['cpu']['usage_usec'] for r in roles)/1e6
        # Sum per-cgroup deltas on this host's single NVMe device or partition.
        def traffic(key):
            total=0
            for r in roles:
                devices=r['io']
                if physical in devices:
                    total+=devices[physical].get(key,0)
                else:
                    for dev,v in devices.items():
                        block=Path('/sys/dev/block')/dev
                        if (block/'partition').exists() and (block.resolve().parent/'dev').read_text().strip()==physical:
                            total+=v.get(key,0)
            return total
        return cpu,traffic('rbytes'),traffic('wbytes')
    for row in stats:
        label=row['label']
        bounds=json.loads((out/(label+'-bounds.json')).read_text())
        start,end=bounds['start'],bounds['end']
        measured=sorted([s for s in samples if s['phase']==label and start['ns']<s['ns']<end['ns']]+[start,end],key=lambda s:s['ns'])
        row['max_sample_gap_s']=max((b['ns']-a['ns'])/1e9 for a,b in zip(measured,measured[1:]))
        all_names=set(start['roles'])
        for storage_only in (False,True):
            names=all_names & storage_names if storage_only else all_names
            cpu,read,write=[b-a for a,b in zip(totals(start,names),totals(end,names))]
            memory=lambda sample:sum(sample['roles'][name]['memory'] for name in names)
            metrics=dict(cpu_s=cpu,cpu_s_per_1000=1000*cpu/row['count'],read_bytes=read,write_bytes=write,
                         memory_baseline=memory(start),memory_peak=max(map(memory,measured)),
                         memory_delta=memory(end)-memory(start))
            if row['logical_bytes']:
                metrics['cpu_s_per_GiB']=cpu*GIB/row['logical_bytes']
                if label in ('write','create'):
                    metrics['write_amplification']=write/row['logical_bytes']
            if storage_only:
                row['storage']=metrics
            else:
                row.pop('write_amplification',None)
                row.update(metrics)
        for window in ('idle','tail'):
            section=[s for s in samples if s['phase']==label+'/'+window]
            if len(section)>1:
                row[window+'_io_delta']=[b-a for a,b in zip(totals(section[0],all_names)[1:],totals(section[-1],all_names)[1:])]
    return min(s['free'] for s in samples)


def report(out,mode,cfg,rows,headroom,prebuild):
    grouped={}
    for r in rows:
        for phase in r['stats']:
            group=grouped.setdefault(str(r['full'])+'/'+phase['label'],{})
            group.setdefault(r['block'],{})[r['system']]=phase
    summary={}
    for key,blocks in grouped.items():
        summary[key]={}
        for metric in ('files_s','p95_ms','mib_s','cpu_s_per_1000','memory_peak'):
            values={s:[pair[s][metric] for pair in blocks.values() if s in pair and metric in pair[s]]
                    for s in ('hdfs','ozone')}
            ratios={b:pair['ozone'][metric]/pair['hdfs'][metric] for b,pair in blocks.items()
                if all(s in pair and pair[s].get(metric,0)>0 for s in ('hdfs','ozone'))}
            def quartiles(vals):
                if len(vals)<2: return vals*3
                q=statistics.quantiles(vals,method='inclusive')
                return [q[0],statistics.median(vals),q[2]]
            summary[key][metric]={'q1_median_q3':{s:quartiles(v) for s,v in values.items()},
                                 'paired_ratios':ratios,'paired_median':statistics.median(ratios.values()) if ratios else None}
    save(out/'aggregate.json',summary)
    from paired_report import export_pairs
    export_pairs(out.parent if out.name=='partial' else out, out)
    if mode!='pilot':return
    disk=logs=seconds=0
    for r in rows:
        _,size,_,initial,n=r['actual']
        _,fullsize,_,fullinitial,fulln=r['full']
        scale=max(fullsize/max(1,size),fulln/n,fullinitial/max(1,initial),1)
        fixed=r['startup_free']-r['ready_free']
        growth=max(0,r['ready_free']-r['min_free'])
        # D can compress unusually well on Btrfs. Budget uncompressed replicas too.
        payload=3*fullsize*fulln
        disk=max(disk,max(0,fixed)+max(growth*scale,payload))
        fixed_seconds=120*len(r['stats'])+r['setup_seconds']
        pilot_fixed_seconds=10*len(r['stats'])+r['setup_seconds']
        estimate=fixed_seconds+max(0,r['elapsed']-pilot_fixed_seconds)*scale
        seconds+=cfg['pairs']*estimate
        logs+=cfg['pairs']*r['result_bytes']*max(scale,estimate/r['elapsed'])
    available=min(headroom,prebuild)
    need=disk+logs
    result=dict(post_pilot_available_GiB=available/GIB,preflight_GiB=prebuild/GIB,
        estimated_peak_active_member_GiB=disk/GIB,estimated_retained_results_GiB=logs/GIB,
        estimated_additional_GiB=need/GIB,estimated_full_hours=seconds/3600,
        assessment='projected to fit' if need<available else 'projected to exceed available space',
        method='Fresh volumes per member. Scale observed peak growth by largest count/size ratio, floor at three logical replicas. Sum projected retained results for all pairs. Fixed idle/tail and startup plus linearly scaled remaining time. Estimates are sensitive to compression, deferred frees, metadata growth and other host activity.',
        concurrency=[dict(system=r['system'],point=r['full'],phases={p['label']:p['observed'] for p in r['stats']}) for r in rows])
    result['reduced_workload']=reduced_runtime(rows)
    save(out/'sizing.json',result)
    print(json.dumps({k:v for k,v in result.items() if k!='concurrency'},indent=2))


def select_numbers(spec, total, label):
    if spec is None:
        return range(1,total+1)
    numbers=set()
    for part in spec.split(','):
        if not re.fullmatch(r'[0-9]+(?:-[0-9]+)?', part):
            raise SystemExit(f"Invalid {label} selection: {part}")
        ends=list(map(int,part.split('-')))
        if not 1<=ends[0]<=ends[-1]<=total:
            raise SystemExit(f"{label} must be between 1 and {total}")
        numbers.update(range(ends[0],ends[-1]+1))
    return numbers


def reduced_runtime(rows):
    cfg=json.loads((BASE/'workload-12h.json').read_text())
    timings={(tuple(r['actual']),r['system']):r for r in rows}
    seconds=0
    for point in points(cfg,'main'):
        for system in ('hdfs','ozone'):
            r=timings.get((point,system))
            if r is None:
                return {'status':'No matching pilot timing for every selected point'}
            seconds+=cfg['pairs']*(r['elapsed']+110*len(r['stats']))
    return {'estimated_hours':seconds/3600,'target_hours':12,
            'basis':'Matching pilot members plus 110 additional seconds per measured phase, repeated for two pairs.'}


def load_workload(path):
    try:
        cfg=json.loads(path.read_text())
    except (OSError,ValueError) as exc:
        raise SystemExit(f"Cannot read workload {path}: {exc}")
    positive=lambda n:type(n) is int and n>0
    if not isinstance(cfg,dict) or not all(k in cfg for k in
            ("seed","pairs","A","B","probe_files","C","D_MiB","D_files","clients")):
        raise SystemExit(f"Incomplete workload in {path}. See workload.json for required fields.")
    if not all(positive(cfg[k]) for k in ("pairs","probe_files","C","D_MiB","D_files")):
        raise SystemExit("File counts, pairs and D_MiB must be positive integers.")
    if type(cfg["seed"]) is not int or not -(2**63)<=cfg["seed"]<2**63:
        raise SystemExit("The workload seed must fit in a signed 64-bit integer.")
    if not isinstance(cfg["A"],list) or not cfg["A"] or not all(
            isinstance(pair,list) and len(pair)==2 and all(positive(n) for n in pair) for pair in cfg["A"]):
        raise SystemExit("A must contain [file count, size in bytes] pairs.")
    for key,minimum in (("B",0),("clients",1)):
        if not isinstance(cfg[key],list) or not cfg[key] or not all(
                type(n) is int and n>=minimum for n in cfg[key]):
            raise SystemExit(f"{key} must be a nonempty list of integers >= {minimum}.")
    return cfg


def main():
    parser=argparse.ArgumentParser(prog="./run",description="Run paired HDFS and Ozone benchmarks locally.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Examples
  ./run startup
  ./run batch-smoke && ./run batch
  ./run smoke && ./run pilot
  ./run main --preset small --list
  ./run main --preset small --focus-points 4 --repetitions 4
  ./run main --preset small --repetitions 4 --points 2 --pairs 1-2
  ./run main --resume --points 2 --pairs 3-4
  ./run main --resume RUN_ID
  ./run report smoke
  ./run main --preset small --points 1,2 --estimate
  ./run sanity main --slow-seconds 30

Each new run gets a separate results directory. Resume reuses validated cluster runs.
Use ./run pause MODE from another terminal to stop after the current cluster run.""")
    parser.add_argument('mode',choices=['startup','smoke','pilot','main','batch','batch-smoke'],
                        help='Ozone startup check, small functional test, sizing pilot, or paired measurement')
    plan=parser.add_mutually_exclusive_group()
    plan.add_argument('--preset',choices=['small','full'],help='small: 9 points, 2 pairs; full (default): 13 points, 10 pairs')
    plan.add_argument('--workload',type=Path,metavar='FILE',help='load a custom workload JSON')
    parser.add_argument('--repetitions',type=int,metavar='N',help='plan N HDFS/Ozone pairs per point in main (positive even number)')
    parser.add_argument('--resume',nargs='?',const='latest',metavar='RUN_ID',help='continue a saved run; defaults to latest for this mode')
    parser.add_argument('--steps','--step',metavar='RANGE',help='select individual cluster runs, e.g. 1-4,7')
    parser.add_argument('--focus-points',metavar='RANGE',help='create a main plan containing only these points; resume retains this scope')
    parser.add_argument('--points',metavar='RANGE',help='select measurement points, e.g. 1,3-5')
    parser.add_argument('--pairs',metavar='RANGE',help='execute existing paired repetitions, e.g. 1-2')
    parser.add_argument('--estimate',action='store_true',help='estimate selected pending main steps from the latest pilot')
    parser.add_argument('--list',action='store_true',help='preview numbered steps and checkpoint status without Docker')
    args=parser.parse_args()
    mode=args.mode
    layout_mode=mode in ('batch','batch-smoke')
    if layout_mode and (args.workload or args.preset):
        parser.error('The event-layout experiment uses its fixed workload.')
    if args.repetitions is not None and (mode!='main' or args.repetitions<2 or args.repetitions%2):
        parser.error('--repetitions requires main and an even number >= 2 (balanced starting order)')
    if args.focus_points and (mode!='main' or args.resume):
        parser.error('--focus-points is for a new main run. Resume automatically uses its saved scope.')
    workload_path=args.workload
    if args.preset:
        workload_path=BASE/('workload-12h.json' if args.preset=='small' else 'workload.json')
    results=BASE/'results'
    results.mkdir(exist_ok=True)
    if not (args.list or args.estimate):
        import fcntl
        lock=(results/'.run.lock').open('a')
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            sys.exit("Another benchmark is active. Stop it or wait for it to finish before resuming.")
    if args.resume:
        parent=results/mode
        if args.resume=='latest':
            runs=sorted(parent.glob('20*/workload.json'))
            if not runs: sys.exit(f"No {mode} run to resume")
            out=runs[-1].parent
        else:
            if not re.fullmatch(r'\d{8}-\d{6}-[a-f0-9]{8}',args.resume): sys.exit("Invalid run ID")
            out=parent/args.resume
        cfg=load_workload(out/'workload.json')
        if workload_path:
            requested=load_workload(workload_path)
            if args.repetitions is not None: requested['pairs']=args.repetitions
            if 'focus_points' in cfg:
                requested.setdefault('focus_points',cfg['focus_points'])
            if requested!=cfg: parser.error('Requested workload differs from the saved plan. Resume without workload flags.')
        if args.repetitions is not None and args.repetitions!=cfg['pairs']:
            parser.error('Saved repetition count differs. Start a new run to change its plan.')
        tag=out.name
    else:
        cfg=load_workload(workload_path or BASE/('workload-12h.json' if layout_mode else 'workload.json'))
        if layout_mode: cfg['pairs']=4 if mode=='batch' else 2
        if args.repetitions is not None: cfg['pairs']=args.repetitions
        tag=datetime.datetime.now().strftime('%Y%m%d-%H%M%S')+'-'+uuid.uuid4().hex[:8]
        out=results/mode/tag
    if type(cfg['pairs']) is not int or cfg['pairs']<2 or cfg['pairs']%2 or cfg['C']%4 or cfg['D_files']!=8: raise SystemExit("Expected a positive even number of pairs, C divisible by four and eight D files")
    orders=[['hdfs','ozone'],['ozone','hdfs']]*(cfg['pairs']//2) if mode in ('main','batch') else [['hdfs','ozone']]
    if mode=='startup': orders=[['ozone']]
    random.Random(cfg['seed']).shuffle(orders)
    all_points=list(points(cfg,mode))
    point_count=len(all_points)
    if args.focus_points is not None:
        cfg['focus_points']=sorted(select_numbers(args.focus_points,point_count,'focus point'))
    focus=cfg.get('focus_points',list(range(1,point_count+1)))
    if 'focus_points' in cfg and (mode!='main' or not isinstance(focus,list) or not focus
            or any(type(n) is not int or not 1<=n<=point_count for n in focus) or len(set(focus))!=len(focus)):
        parser.error('Saved focus_points must be unique main point numbers within the workload.')
    matrix=[(ix,point) for ix,point in enumerate(all_points) if ix+1 in focus]
    total=len(matrix)*sum(map(len,orders))
    selected_steps=select_numbers(args.steps,total,'step')
    selected_points=select_numbers(args.points,point_count,'point')
    selected_pairs=select_numbers(args.pairs,len(orders),'pair')
    def selected(number,ix,block):
        return number in selected_steps and ix+1 in selected_points and block+1 in selected_pairs
    if not any(selected(k,ix,block) for k,(ix,block) in enumerate(
            ((ix,block) for ix,_ in matrix for block,order in enumerate(orders) for _ in order),1)):
        sys.exit("The selected steps, points and pairs do not overlap.")
    if args.estimate:
        if mode!='main': parser.error('--estimate is for main measurements')
        from paired_report import estimate
        pending=[]
        number=0
        for ix,point in matrix:
            for block,order in enumerate(orders):
                for system in order:
                    number+=1
                    status=out/f"{ix:02}-{point[0]}-{block:02}-{system}"/'status.json'
                    if selected(number,ix,block) and not (status.exists() and json.loads(status.read_text())['status']=='validated'):
                        pending.append((point,system))
        estimate(results,pending)
        return
    if args.list:
        number=0
        for ix,full in matrix:
            for block,order in enumerate(orders):
                for system in order:
                    number+=1
                    if not selected(number,ix,block): continue
                    path=out/f"{ix:02}-{full[0]}-{block:02}-{system}"/'status.json'
                    state=json.loads(path.read_text())['status'] if path.exists() else 'pending'
                    case,size,w,preload,n=scaled(full,mode)
                    print(f"{number}/{total}  {system:5}  point {ix+1}  pair {block+1}  "
                          f"case {case}: {n} files × {size} B, {w} clients, {preload} preloaded  [{state}]")
        return
    out.mkdir(parents=True,exist_ok=bool(args.resume))
    if args.resume: (out/"pause-requested").unlink(missing_ok=True)
    print(out,flush=True)
    frozen_files=[BASE/name for name in ('config.py','Dockerfile','monitor.py')]+sorted((BASE/'client').glob('*.java'))
    if layout_mode: frozen_files += [BASE/'batch_layout.py', BASE/'batch/Dockerfile', BASE/'batch/BatchLayout.java']
    hashes={str(p.relative_to(BASE)):hashlib.sha256(p.read_bytes()).hexdigest() for p in frozen_files}
    snapshot=out/'configuration-hashes.json'
    if snapshot.exists() and json.loads(snapshot.read_text())!=hashes:
        sys.exit("Cluster configuration or client sources changed. Restore the saved version or start a new run.")
    if not snapshot.exists(): save(snapshot,hashes)
    log=out/'driver.log'
    if not args.resume: save(out/'workload.json',cfg)
    progress.begin(f'Checking Docker and host resources; detailed log {log}')
    root=Path(command(['docker','info','--format','{{.DockerRootDir}}'],log).strip())
    before=free(root)
    command([BASE/'preflight.sh'],log)
    source=command(['findmnt','-n','-o','SOURCE','-T',root],log).split('[')[0].strip()
    device_name=Path(source).resolve().name
    sysdev=Path('/sys/class/block')/device_name
    if (sysdev/'partition').exists(): sysdev=sysdev.resolve().parent
    device=sysdev/'stat'
    device.read_text()
    if (out/'disk.json').exists():
        original=json.loads((out/'disk.json').read_text())
        if original['device']!=str(device) or original['root']!=str(root): sys.exit('Docker storage changed since this run started')
        before=original['before_build']
    else: save(out/'disk.json',dict(device=str(device),device_number=(sysdev/'dev').read_text().strip(),root=str(root),before_build=before))
    progress.begin(f'Building benchmark image; Docker output in {log}',log)
    command(['docker','build','-t',IMAGE,BASE],log,timeout=3600)
    if subprocess.run(['docker','image','inspect',OZONE],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
        progress.begin('Pulling Apache Ozone image')
        command(['docker','pull',OZONE],log,timeout=1800)
    images=json.loads(command(['docker','image','inspect',IMAGE,OZONE],log))
    if (out/'images.json').exists():
        original=json.loads((out/'images.json').read_text())
        if [im['Id'] for im in images]!=[im['Id'] for im in original]:
            sys.exit("Image IDs changed. Use the original images or start a new run.")
    else: save(out/'images.json',images)
    if layout_mode and not (out/'batch.jar').exists():
        progress.begin('Compiling indexed-batch client')
        build_batch_jar(out, log)
    rows=[]
    history=out/'failures.json'
    failures=json.loads(history.read_text()) if history.exists() else []
    initial_failures=len(failures)
    current=0
    for ix,full in matrix:
        actual=scaled(full,mode)
        for block,order in enumerate(orders):
            for system in order:
                d=out/f"{ix:02}-{full[0]}-{block:02}-{system}"
                current+=1
                if (d/'status.json').exists():
                    saved=json.loads((d/'status.json').read_text())
                    if saved['status']=='validated':
                        rows.append(saved)
                        print(f"{mode} {current}/{total} {d.name} already validated",flush=True)
                        continue
                if not selected(current,ix,block): continue
                pause=out/'pause-requested'
                if pause.exists():
                    pause.unlink()
                    sys.exit(f"Paused before step {current}. Continue with ./run {mode} --resume {tag}")
                project='hob-'+tag.lower()+'-'+d.name.lower()
                if d.exists():
                    # Recover an abrupt stop before reusing this member's project name.
                    if (d/'compose.json').exists():
                        command(['docker','compose','-f',d/'compose.json','-p',project,'--profile',system,
                                 'down','--volumes','--timeout','15'],log,timeout=180)
                    archive=out/'attempts'/d.name
                    archive.mkdir(parents=True,exist_ok=True)
                    d.rename(archive/uuid.uuid4().hex[:8])
                d.mkdir()
                m=Member(d,system,mode,root,device,cfg['seed'],project)
                progress.member=f"{mode} {current}/{total} | {system} case {full[0]} block {block+1} |"
                progress.begin(f"{actual[4]} files of {actual[1]} bytes, {actual[2]} clients, {actual[3]} preloaded; log {m.log}")
                started=time.monotonic()
                rec=dict(system=system,block=block,order=order,full=full,actual=actual,startup_free=free(root))
                save(d/'status.json',dict(status='started',**rec))
                try:
                    m.start(warmup_files=1 if mode=='startup' else 8)
                    rec.update(ready_free=free(root),setup_seconds=time.monotonic()-started)
                    if layout_mode:
                        from batch_layout import measure
                        rec['layouts']=measure(m,block,actual[4],progress)
                    elif mode!='startup': m.work(actual)
                    m.mon.close()
                    m.mon=None
                    rec['min_free']=resources(d,m.stats)
                    rec['stats']=m.stats
                    storage=['dn1','dn2','dn3']+(['nn'] if system=='hdfs' else ['om','scm'])
                    rec['state_allocated_KiB']={r:int(m.run('du','-sk','/state',role=r).split()[0]) for r in storage}
                except BaseException as exc:
                    progress.say(f'Failed: {exc}')
                    failures.append(dict(member=d.name,error=traceback.format_exc(),**rec))
                    save(out/'failures.json',failures)
                    save(d/'status.json',dict(status='failed',**failures[-1]))
                    if mode=='main' and isinstance(exc,Exception):
                        continue
                    raise
                finally:
                    try:
                        if m.mon: m.mon.close()
                    finally:
                        progress.begin("Saving logs and cleaning up this member's containers and volumes")
                        try:
                            m.run('chown','-R',f'{os.getuid()}:{os.getgid()}','/results',timeout=120,check=False)
                            m.call('logs','--no-color',timeout=120,check=False)
                        finally: m.call('down','--volumes','--timeout','15',timeout=180)
                rec.update(elapsed=time.monotonic()-started,after_cleanup_free=free(root),
                    result_bytes=sum(p.stat().st_size for p in d.rglob('*') if p.is_file()))
                save(d/'status.json',dict(status='validated',**rec))
                progress.say(f"Validated and cleaned up in {duration(rec['elapsed'])}")
                rows.append(rec)
                if not args.resume: save(out/'runs.json',rows)
    save(out/'runs.json',rows)
    if len(rows)<total:
        if layout_mode and rows:
            from batch_layout import export
            export(out,rows)
        if mode=='main' and rows:
            partial=out/'partial'
            partial.mkdir(exist_ok=True)
            report(partial,mode,cfg,rows,free(root),before)
        progress.say(f"{len(rows)}/{total} validated. Continue with ./run {mode} --resume {tag}")
        if len(failures)>initial_failures: raise SystemExit(1)
        return
    progress.member=mode
    progress.begin('Writing run summary')
    if layout_mode:
        from batch_layout import export
        export(out,rows)
    elif mode=='startup':
        progress.say('PASS: three healthy Ozone DataNodes, FSO bucket, YARN services, counters and 4 KiB readback verified')
    else:
        report(out,mode,cfg,rows,free(root),before)
    if failures: progress.say(f'{len(failures)} earlier failed attempts retained in failures.json and attempt logs')

if __name__=='__main__':
    thread=Thread(target=progress.run,daemon=True)
    thread.start()
    try:
        main()
        if '--list' not in sys.argv: progress.say('Complete')
    except KeyboardInterrupt:
        sys.exit('Interrupted. See the run directory for logs.')
    finally:
        progress.stop.set()
        thread.join()
