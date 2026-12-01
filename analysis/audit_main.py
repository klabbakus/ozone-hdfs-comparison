import csv
import json
import math
import sys
import tempfile
from pathlib import Path
from paths import MAIN, ROOT
sys.path.insert(0, str(ROOT))
from bench import load_workload, points
from paired_report import export_pairs
from collections import Counter
out = MAIN
cfg = load_workload(out / 'workload.json')
raw = json.loads((out / 'runs.json').read_text())
agg = json.loads((out / 'aggregate.json').read_text())
pts = list(points(cfg, 'main'))
counts = Counter()
records = {}
for p in out.rglob('*'):
    if not p.is_file():
        continue
    if p.suffix == '.json':
        json.loads(p.read_bytes())
        counts['json'] += 1
    if p.suffix == '.log':
        for line in p.open('rb'):
            assert b'\x00' not in line, p
        counts['logs'] += 1
for d in sorted(out.glob('*/status.json')):
    dest = d.parent
    id, case, block, sys = dest.name.split('-')
    r = json.loads(d.read_text())
    assert r['status'] == 'validated' and tuple(r['actual']) == pts[int(id)] and (r['block'] == int(block)) and (r['system'] == sys)
    assert r['order'][0] != r['order'][1]
    rec = {k: v for k, v in r.items() if k != 'status'}
    assert rec in raw and (id, block, sys) not in records
    records[id, block, sys] = r
    before = 0
    for line in (dest / 'samples.jsonl').open():
        sample = json.loads(line)
        assert sample['ns'] > before and len(sample['roles']) == (8 if sys == 'hdfs' else 9)
        before = sample['ns']
        counts['samples'] += 1
    for ev in dest.glob('*-events'):
        indices = set()
        for f in ev.glob('*.csv'):
            with f.open() as stream:
                for row in csv.DictReader(stream):
                    i = int(row['index'])
                    assert i not in indices and row['success'] == 'true'
                    assert 0 <= int(row['latency_ns']) <= int(row['end_ns']) - int(row['start_ns'])
                    indices.add(i)
        assert indices == set(range(len(indices)))
    for stat in r['stats']:
        assert stat['observed'] == stat['target']
        if 'p95_ms' in stat:
            data = [x for f in (dest / (stat['label'] + '-events')).glob('*.csv') for x in csv.DictReader(f.read_text().splitlines())]
            assert len(data) == stat['count']
            assert math.isclose(stat['seconds'], (max((int(x['end_ns']) for x in data)) - min((int(x['start_ns']) for x in data))) / 1000000000.0)
        else:
            jobs = json.loads((dest / (stat['label'] + '-history.json')).read_text())
            assert jobs['state'] == 'SUCCEEDED'
            attempts = json.loads((dest / (stat['label'] + '-attempts.json')).read_text())
            assert all((x['state'] == 'SUCCEEDED' for x in attempts))
            assert math.isclose(stat['seconds'], (jobs['finishTime'] - jobs['submitTime']) / 1000)
        counts['phases'] += 1
    assert 'Removed' in (dest / 'commands.log').read_text(encoding='utf-8').rsplit('down --volumes', 1)[-1]
assert len(records) == len(raw) == 36
with tempfile.TemporaryDirectory() as tmp:
    t = Path(tmp)
    export_pairs(out, t)
    assert (t / 'paired.csv').read_text() == (out / 'paired.csv').read_text()
    for r in raw:
        for s in r['stats']:
            group = agg[str(tuple(r['full'])) + '/' + s['label']]
            for metric in group:
                pair = [z for z in raw if z['full'] == r['full'] and z['block'] == r['block']]
                v = {z['system']: next((y for y in z['stats'] if y['label'] == s['label'])).get(metric, 0) for z in pair}
                if min(v.values()) > 0:
                    assert math.isclose(group[metric]['paired_ratios'][str(r['block'])], v['ozone'] / v['hdfs'])
print(counts)
