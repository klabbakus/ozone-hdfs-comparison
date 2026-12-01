from pathlib import Path
import math
import csv
import json
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from paths import MAIN, FIGURES
root = MAIN
with (root / 'paired.csv').open() as f:
    summary = {int(r['pair']): r for r in csv.DictReader(f) if r['point'] == '4' and r['phase'] == 'create'}
fig, axes = plt.subplots(1, 2, sharex=True, sharey=True, figsize=(6.3, 3.0))
for ax, system in zip(axes, ['hdfs', 'ozone']):
    for block, color, style in [(0, '#1E566B', '-'), (1, '#A74521', '--')]:
        member = root / f'03-A-{block:02d}-{system}'
        status = json.loads((member / 'status.json').read_text())
        assert status['status'] == 'validated' and status['actual'] == ['A', 4096, 4, 0, 2048]
        events = []
        files = sorted((member / 'create-events').glob('*.csv'))
        assert len(files) == 4
        for file in files:
            with file.open() as f:
                events.extend(csv.DictReader(f))
        assert len(events) == 2048 and {int(r['index']) for r in events} == set(range(2048))
        assert all((r['success'] == 'true' and int(r['end_ns']) > int(r['start_ns']) for r in events))
        start = min((int(r['start_ns']) for r in events))
        times = sorted(((int(r['end_ns']) - start) / 1000000000.0 for r in events))
        assert math.isclose(2048 / times[-1], float(summary[block + 1][system + '_files_s']))
        ax.step([0, *times], range(2049), where='post', color=color, linestyle=style, linewidth=1.6, label=f'Block {block + 1}')
        ax.plot(times[-1], 2048, 'o', color=color, ms=3, clip_on=False)
    ax.set(title=system.upper() if system == 'hdfs' else 'Ozone', xlim=(0, 68), ylim=(0, 2140), xticks=[0, 15, 30, 45, 60], yticks=[0, 512, 1024, 1536, 2048])
    ax.grid(axis='y', color='#d6dbdd', linewidth=0.65)
    ax.set_axisbelow(True)
    ax.spines[['right', 'top']].set_visible(False)
axes[0].set_ylabel('Completed files')
fig.supxlabel('Seconds since first create started', fontsize=10, y=0.07)
axes[0].legend(frameon=False, loc='lower right', fontsize=8)
fig.subplots_adjust(left=0.115, right=0.98, bottom=0.26, top=0.88, wspace=0.13)
fig.savefig(FIGURES / 'creationtrace.png', dpi=280)
