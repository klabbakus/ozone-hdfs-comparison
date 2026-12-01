"""Measure fixed-size event layouts; keep benchmark output separate from cases A–D."""
import csv
import math
import shutil
import statistics
from pathlib import Path


def measure(member, block, count, progress):
    jar = member.out.parent / 'batch.jar'
    shutil.copyfile(jar, member.out / 'batch.jar')
    layouts = ['individual', 'indexed']
    if block % 2:
        layouts.reverse()
    observations = []
    for layout in layouts:
        progress.begin(f'{layout}: ingest, seeded lookups and verified scan ({count} events)')
        member.mon.phase = layout
        name = f'{layout}.csv'
        member.run('hadoop', 'jar', '/results/batch.jar', 'local.bench.BatchLayout',
                   member.path + '/' + layout, count, member.seed, layout, '/results/' + name)
        with (member.out / name).open() as stream:
            rows = list(csv.DictReader(stream))
        metrics = {}
        ids = set()
        for phase, expected in [('ingest', 1), ('first_lookup', 4), ('repeat_lookup', count-4), ('scan', 1)]:
            selected = [r for r in rows if r['phase'] == phase]
            times = sorted(int(r['elapsed_ns']) for r in selected)
            if len(times) != expected or times[0] <= 0:
                raise ValueError(f'Incomplete {layout} {phase} timings')
            if phase.endswith('lookup'):
                ids.update(int(row['index']) for row in selected)
                metrics[phase + '_median_ms'] = statistics.median(times)/1e6
                metrics[phase + '_p95_ms'] = times[math.ceil(.95*len(times))-1]/1e6
            else:
                metrics[phase + '_seconds'] = times[0]/1e9
        if ids != set(range(count)) or len(rows) != count+2:
            raise ValueError(f'Incomplete {layout} record IDs')
        observations.append(dict(system=member.system, pair=block+1, layout=layout,
                                 layout_order=layouts.index(layout)+1, records=count, **metrics))
    return observations


def export(out, members):
    rows = [r for member in members for r in member['layouts']]
    path = Path(out) / 'layout-results.csv'
    with path.with_suffix('.tmp').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    path.with_suffix('.tmp').replace(path)
