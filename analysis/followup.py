from pathlib import Path
import math, json, csv
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from paths import FOLLOWUP, FIGURES
root = FOLLOWUP
rows = list(csv.DictReader((root / 'paired.csv').open()))
records = json.loads((root / 'runs.json').read_text())
assert len(records) == 8 and len(rows) == 12
fig, axes = plt.subplots(2, 2, sharex=True, sharey=True, figsize=(6.3, 4.0))
for block, axis in enumerate(axes.flat):
    for sys, color, style in [('hdfs', '#20596f', '-'), ('ozone', '#a84421', '--')]:
        path = root / f'03-A-{block:02d}-{sys}'
        status = json.loads((path / 'status.json').read_text())
        assert status['status'] == 'validated' and status['actual'] == ['A', 4096, 4, 0, 2048]
        for phase in ['create', 'open', 'read']:
            stat = next((s for s in status['stats'] if s['label'] == phase))
            ref = next((r for r in rows if r['phase'] == phase and int(r['pair']) == block + 1))
            assert int(ref[sys + '_failed_attempts']) == 0 and stat['target'] == stat['observed'] == 4
            events = [r for f in (path / (phase + '-events')).glob('*.csv') for r in csv.DictReader(f.open())]
            assert len(events) == 2048 and {int(r['index']) for r in events} == set(range(2048)) and all((r['success'] == 'true' for r in events))
            start = min((int(r['start_ns']) for r in events))
            ends = sorted(((int(r['end_ns']) - start) / 1000000000.0 for r in events))
            assert math.isclose(2048 / ends[-1], float(ref[sys + '_files_s']))
            if phase == 'create':
                axis.step([0, *ends], range(2049), where='post', color=color, ls=style, lw=1.6, label='HDFS' if sys == 'hdfs' else 'Ozone')
                axis.plot(ends[-1], 2048, 'o', color=color, ms=3)
    axis.set_title(f'Block {block + 1}', fontsize=10)
    axis.grid(axis='y', alpha=0.25)
    axis.set(xticks=[0, 10, 20, 30, 40, 50], yticks=[0, 1024, 2048], xlim=(0, 52), ylim=(0, 2180))
    axis.spines[['top', 'right']].set_visible(False)
axes[0, 1].legend(loc='lower right', frameon=False, fontsize=8)
fig.supylabel('Completed files', fontsize=10)
fig.supxlabel('Seconds since first create started', fontsize=10)
fig.tight_layout()
fig.savefig(FIGURES / 'followup.png', dpi=240)
print('Verified 24 phases, 49,152 event rows.')
