"""Paired CSV export and selection-aware pilot estimates."""
import argparse
import csv
import json
import os
from collections import Counter
from pathlib import Path


def read(path):
    return json.loads(path.read_text())


def export_pairs(source, destination):
    from bench import resources
    failures=Counter(r['member'] for r in read(source/'failures.json')) if (source/'failures.json').exists() else Counter()
    pairs={}
    for path in sorted(source.glob('*/status.json')):
        record=read(path)
        point,case,block,system=path.parent.name.split('-')
        pair=pairs.setdefault((int(point)+1,case,int(block)+1),{})
        stats=record.get('stats',[]) if record['status']=='validated' else []
        if any('storage' not in row for row in stats):
            resources(path.parent,stats)
        pair[system]=(record['status'],failures[path.parent.name],{r['label']:r for r in stats})
    fields=['point','case','pair','phase']
    metrics=['files_s','mib_s','p95_ms','target','observed','max_sample_gap_s','sampling_gap_over_2s']
    costs=['cpu_s','cpu_s_per_1000','cpu_s_per_GiB','memory_peak','read_bytes','write_bytes','write_amplification']
    groups=['storage','whole']
    for system in ('hdfs','ozone'):
        fields.extend(system+'_'+key for key in ['status','failed_attempts',*metrics])
        fields.extend(f'{system}_{group}_{key}' for group in groups for key in costs)
    ratios=['files_s','mib_s','p95_ms','storage_cpu_s','storage_memory_peak']
    fields.extend('ozone_over_hdfs_'+key for key in ratios)
    path=destination/'paired.csv'
    with path.with_suffix('.csv.tmp').open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=fields)
        writer.writeheader()
        for (point,case,block),members in pairs.items():
            phases=sorted({label for _,_,stats in members.values() for label in stats}) or ['']
            for phase in phases:
                row=dict(point=point,case=case,pair=block,phase=phase)
                for system in ('hdfs','ozone'):
                    status,failed,stats=members.get(system,('pending',0,{}))
                    prefix=system+'_'
                    row[prefix+'status']=status
                    row[prefix+'failed_attempts']=failed
                    if phase not in stats: continue
                    stat=stats[phase]
                    row.update({prefix+k:stat[k] for k in metrics if k in stat})
                    row[prefix+'sampling_gap_over_2s']=stat['max_sample_gap_s']>2
                    for group in groups:
                        data=stat['storage'] if group=='storage' else stat
                        row.update({prefix+group+'_'+k:data[k] for k in costs if k in data})
                for k in ratios:
                    h,o=row.get('hdfs_'+k,0),row.get('ozone_'+k,0)
                    if h>0 and o>0: row['ozone_over_hdfs_'+k]=o/h
                writer.writerow(row)
    path.with_suffix('.csv.tmp').replace(path)
    print(f"Paired results: {path}")
    return path


def estimate(results,pending):
    print(f"{len(pending)} selected, unvalidated cluster runs")
    if not pending: return
    catalogs=sorted((results/'pilot').glob('20*/runs.json'))
    if not catalogs:
        previous=sorted(results.glob('*/*/disk.json'),key=lambda p:p.stat().st_mtime)
        if previous:
            root=read(previous[-1])['root']
            stat=os.statvfs(root)
            print(f"Current free space {stat.f_bavail*stat.f_frsize/2**30:.2f} GiB on {root}")
        print("Awaiting pilot timings. Run ./run pilot, then repeat this command.")
        return
    pilot=catalogs[-1]
    rows=read(pilot)
    root=read(pilot.parent/'disk.json')['root']
    stat=os.statvfs(root)
    free=stat.f_bavail*stat.f_frsize
    setup=windows=work=peak=logs=0
    missing=[]
    for point,system in pending:
        r=next((r for r in rows if r['system']==system and tuple(r['actual'])==point),None)
        if r is None:
            r=next((r for r in rows if r['system']==system and tuple(r['full'])==point),None)
        if r is None:
            missing.append((point,system))
            continue
        _,size,_,initial,n=point
        _,ps,_,pi,pn=r['actual']
        scale=max(1,size/max(1,ps),initial/max(1,pi),n/pn)
        phases=len(r['stats'])
        variable=max(0,r['elapsed']-r['setup_seconds']-10*phases)*scale
        seconds=r['setup_seconds']+120*phases+variable
        setup+=r['setup_seconds']
        windows+=120*phases
        work+=variable
        logs+=r['result_bytes']*max(scale,seconds/r['elapsed'])
        growth=max(0,r['ready_free']-r['min_free'])
        peak=max(peak,max(0,r['startup_free']-r['ready_free'])+max(growth*scale,3*size*n))
    print(f"Pilot {pilot.parent.name}; current free space {free/2**30:.2f} GiB on {root}")
    if missing:
        print(f"Missing comparable pilot timings for {len(missing)} selected runs. No overall estimate yet.")
        return
    print(f"Estimated {(setup+windows+work)/3600:.2f} h total: {setup/3600:.2f} h startup/warmup, "
          f"{windows/3600:.2f} h monitoring windows, {work/3600:.2f} h execution/validation/cleanup")
    print(f"Projected peak cluster growth {peak/2**30:.2f} GiB plus {logs/2**30:.2f} GiB retained results: "
          + ("fits current headroom" if peak+logs<free else "exceeds current headroom"))


if __name__=='__main__':
    from config import BASE
    parser=argparse.ArgumentParser(prog='./run report',description='Export one CSV row per phase and pair from saved runs.')
    parser.add_argument('mode',choices=['smoke','pilot','main'])
    parser.add_argument('run_id',nargs='?')
    args=parser.parse_args()
    runs=sorted(p.parent for p in (BASE/'results'/args.mode).glob('20*/workload.json') if not args.run_id or p.parent.name==args.run_id)
    if not runs: parser.exit(1,'No matching run found.\n')
    export_pairs(runs[-1],runs[-1])
