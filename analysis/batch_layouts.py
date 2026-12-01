from pathlib import Path
import csv, json, statistics as st, math
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from paths import BATCH, FIGURES
root = BATCH
rows = list(csv.DictReader((root / 'layout-results.csv').open()))
assert len(rows) == len({(r['system'], r['pair'], r['layout']) for r in rows}) == 16
for r in rows:
    member = root / f"00-E-{int(r['pair']) - 1:02d}-{r['system']}"
    assert json.loads((member / 'status.json').read_text())['status'] == 'validated'
    events = list(csv.DictReader((member / (r['layout'] + '.csv')).open()))
    assert len(events) == 2050
    ids = [int(x['index']) for x in events if 'lookup' in x['phase']]
    assert sorted(ids) == list(range(2048))
    for phase in ['ingest', 'scan', 'first_lookup', 'repeat_lookup']:
        v = sorted((int(x['elapsed_ns']) for x in events if x['phase'] == phase))
        assert len(v) == {'ingest': 1, 'scan': 1, 'first_lookup': 4, 'repeat_lookup': 2044}[phase]
        metrics = {phase + '_seconds': v[0] / 1000000000.0} if len(v) == 1 else {phase + '_median_ms': st.median(v) / 1000000.0, phase + '_p95_ms': v[math.ceil(0.95 * len(v)) - 1] / 1000000.0}
        assert all((math.isclose(float(r[k]), n) for k, n in metrics.items()))
fig, ax = plt.subplots(figsize=(6.1, 3.0))
metrics = [('ingest_seconds', 'Ingest'), ('scan_seconds', 'Full scan'), ('repeat_lookup_median_ms', 'Lookup median'), ('repeat_lookup_p95_ms', 'Lookup p95')]
for j, (sys, color, marker) in enumerate([('hdfs', '#20596f', 'o'), ('ozone', '#a84421', 's')]):
    for i, (metric, title) in enumerate(metrics):
        vals = []
        for pair in range(1, 5):
            d = {r['layout']: float(r[metric]) for r in rows if r['system'] == sys and int(r['pair']) == pair}
            vals.append(d['indexed'] / d['individual'])
        y = 3 - i + (0.12 if j == 0 else -0.12)
        ax.hlines(y, min(vals), max(vals), color=color, lw=1)
        ax.scatter(vals, [y] * 4, s=25, marker=marker, edgecolor=color, facecolor='none', label=(sys.upper() if sys == 'hdfs' else 'Ozone') if i == 0 else None)
ax.set_xscale('log')
ax.axvline(1, color='#444', lw=0.8, ls='--')
ax.set_yticks(range(4), [k[1] for k in metrics][::-1])
ax.set_xticks([0.01, 0.1, 1, 10], ['0.01', '0.1', '1', '10'])
ax.set_xlim(0.009, 22)
ax.set_ylim(-0.5, 3.5)
ax.set_xlabel('Time ratio: indexed / individual (log scale)')
ax.legend(loc='upper right', frameon=False, fontsize=8)
ax.spines[['right', 'top']].set_visible(False)
fig.tight_layout()
fig.savefig(FIGURES / 'batchratio.png', dpi=250)
plt.close(fig)
