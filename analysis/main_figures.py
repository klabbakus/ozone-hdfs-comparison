from pathlib import Path
import csv, json
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import numpy as np
from paths import MAIN, FIGURES
w = FIGURES
run = MAIN
rows = list(csv.DictReader((run / 'paired.csv').open()))

def values(point, phase, metric):
    return [[float(r[system + '_' + metric]) for r in rows if int(r['point']) == point and r['phase'] == phase] for system in ('hdfs', 'ozone')]
colors = ['#175976', '#BC521E']
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10, 'axes.spines.right': False, 'axes.spines.top': False, 'axes.spines.left': False, 'axes.spines.bottom': False, 'text.color': '#193746', 'axes.labelcolor': '#324954', 'xtick.color': '#324954', 'ytick.color': '#324954', 'axes.axisbelow': True})

def graph(idx, title, unit, labels, sets):
    fig, ax = plt.subplots(figsize=(7, 3.0))
    fig.subplots_adjust(left=0.3, right=0.95, top=0.75, bottom=0.18)
    fig.text(0.02, 0.93, title, fontsize=15, weight='bold', va='center')
    fig.legend(handles=[Line2D([], [], color=c, marker='o', label=name, linewidth=2) for c, name in zip(colors, ['HDFS', 'Ozone'])], loc='upper left', bbox_to_anchor=(0.012, 0.875), ncol=2, frameon=False, fontsize=10)
    for j, dataset in enumerate(sets):
        for k, vals in enumerate(dataset):
            y = j + (-0.15 if k == 0 else 0.15)
            ax.plot(vals, [y, y], color=colors[k], lw=3)
            ax.scatter(vals, [y, y], c=colors[k], s=28, zorder=3)
    ax.set_yticks(range(len(labels)), labels)
    ax.set_ylim(len(labels) - 0.6, -0.45)
    ax.set_xlim(left=0)
    ax.set_xlabel(unit)
    ax.grid(axis='x', color='#d9e3e7')
    ax.tick_params(length=0, pad=5)
    fig.savefig(w / f'fig{idx}.png', dpi=220)
    plt.close(fig)
graph(1, 'Small-file creation', 'Completed creates (files/s)', ['64 KiB · 1 client', '64 KiB · 4 clients', '4 KiB · 1 client', '4 KiB · 4 clients'], [values(i, 'create', 'files_s') for i in range(1, 5)])
graph(2, 'Sequential transfer over the complete job', 'Logical throughput (MiB/s)', ['Write · 1 map', 'Write · 4 maps', 'First read · 1 map', 'First read · 4 maps', 'Repeat read · 1 map', 'Repeat read · 4 maps'], [values(i, ph, 'mib_s') for ph in ['write', 'first-read', 'repeat-read'] for i in [8, 9]])
graph(3, 'Storage service CPU usage', 'CPU seconds per 1,000 creates', ['64 KiB · 1 client', '64 KiB · 4 clients', '4 KiB · 1 client', '4 KiB · 4 clients'], [values(i, 'create', 'storage_cpu_s_per_1000') for i in range(1, 5)])
fig, ax = plt.subplots(1, 2, figsize=(6.3, 2.6))
for a, phase, title in zip(ax, ['create', 'open'], ['Create', 'Open']):
    for j, (sys, color, mark) in enumerate([('hdfs', '#215777', 'o'), ('ozone', '#9e471f', 's')]):
        for pair, fill in zip(sorted({r['pair'] for r in rows}), ['none', color]):
            y = [float(next((r for r in rows if r['point'] == k and r['pair'] == pair and (r['phase'] == phase)))[sys + '_files_s']) for k in ['5', '6']]
            a.scatter([-0.08 + 0.16 * j, 1 - 0.08 + 0.16 * j], y, marker=mark, edgecolors=color, facecolors=fill, s=34, label=sys.upper() if fill == 'none' else None)
    a.set(xticks=[0, 1], xticklabels=['0', '1562'], xlim=(-0.35, 1.35), ylim=(0, 110 if phase == 'create' else 460), title=title, xlabel='Preloaded files')
    a.grid(axis='y', alpha=0.25)
    a.spines[['top', 'right']].set_visible(False)
ax[0].set_ylabel('Operations per second')
ax[1].legend(loc='lower right', fontsize=8)
fig.tight_layout()
fig.savefig(FIGURES / 'namespace.png', dpi=220)
plt.close(fig)
path = MAIN
fig, aa = plt.subplots(2, 2, figsize=(6.1, 4.35), sharex=True, sharey=True)
for rr, sys in enumerate(['hdfs', 'ozone']):
    for cc, (idx, maps) in enumerate([(7, 1), (8, 4)]):
        folder = path / f'{idx:02d}-D-00-{sys}'
        hist = json.loads((folder / 'write-history.json').read_text())
        at = sorted(json.loads((folder / 'write-attempts.json').read_text()), key=lambda x: x['startTime'])
        starts = np.array([(a['startTime'] - hist['submitTime']) / 1000 for a in at])
        widths = np.array([a['elapsedTime'] / 1000 for a in at])
        wall = (hist['finishTime'] - hist['submitTime']) / 1000
        a = aa[rr, cc]
        a.barh(range(1, 9), widths, left=starts, color='#215777' if rr == 0 else '#9e471f')
        a.axvline(wall, color='#303030', ls=':', lw=1)
        a.set_title(sys.upper() + f' · {maps} map', fontsize=10)
        a.set_yticks([1, 4, 8])
        a.spines[['right', 'top']].set_visible(False)
        if rr == 1:
            a.set_xlabel('Seconds since job submission', fontsize=8)
        if cc == 0:
            a.set_ylabel('Map attempt', fontsize=8)
fig.tight_layout()
fig.savefig(FIGURES / 'timeline.png', dpi=220)
plt.close(fig)
