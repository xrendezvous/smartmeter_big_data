import argparse
import csv
import hashlib
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F


TARIFFS = ('Std', 'ToU')
FIELDS = ['stdorToU', 'rank', 'LCLid', 'year_month', 'valid_days', 'high_evening_day_fraction', 'mean_evening_share',
          'stddev_evening_share']


def save_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False), encoding='utf-8')


def profiles(run, month):
    path = run / 'results' / 'monthly'
    if not path.is_dir():
        raise FileNotFoundError(f'Monthly directory not found: {path}')

    spark = (SparkSession.builder.appName('smartmeter-report-tools').config('spark.eventLog.enabled', 'false')
        .config('spark.sql.shuffle.partitions', '4').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')

    try:
        rows = (spark.read.parquet(str(path)).filter(F.col('eligible_for_group') & (F.col('year_month') == month))
            .select(*[k for k in FIELDS if k != 'rank']).collect())
    finally:
        spark.stop()

    result = {t: [] for t in TARIFFS}
    for row in rows:
        if row.stdorToU in result:
            result[row.stdorToU].append(row.asDict())

    if any(not result[t] for t in TARIFFS):
        raise ValueError(f'Both tariffs need eligible profiles in {month}')

    return result


def export_top(run, groups, month, count):
    output = run / f'households_{month}_top{count}.csv'
    rows = []

    for tariff in TARIFFS:
        ranked = sorted(groups[tariff], key=lambda r: (-r['high_evening_day_fraction'], -r['mean_evening_share'],
                                                       r['LCLid']))[:count]
        rows.extend(dict(row, rank=i) for i, row in enumerate(ranked, 1))

    with output.open('x', encoding='utf-8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    print('EXPORTED:', output)
    for row in rows:
        print(','.join(str(row[k]) for k in FIELDS))


def make_demo(a, run, groups):
    meta = json.loads((run / 'run.json').read_text(encoding='utf-8'))
    if meta['status'] != 'success':
        raise ValueError('Choose a successful full run')

    parent = meta['input_manifest']
    selected = {}
    for tariff in TARIFFS:
        ids = sorted({r['LCLid'] for r in groups[tariff]})
        if len(ids) < a.per_tariff:
            raise ValueError(f'Only {len(ids)} eligible households: {tariff}')

        ids.sort(key=lambda h: (hashlib.sha256(f'{a.seed}|{tariff}|{h}'.encode()).hexdigest(), h))
        selected[tariff] = ids[:a.per_tariff]

    wanted = {(h, t) for t, ids in selected.items() for h in ids}
    out = Path(a.output)
    out.mkdir(parents=True, exist_ok=True)

    target = out / 'measurements.csv'
    manifest = out / 'manifest.json'
    if target.exists() or manifest.exists():
        raise FileExistsError(f'Demo output already exists: {out}')

    partial = out / 'measurements.csv.partial'
    base = Path(a.input_root).resolve()
    counts = {t: 0 for t in TARIFFS}
    seen = set()
    digest = hashlib.sha256()

    with partial.open('xb') as dest:
        header = b'LCLid,stdorToU,DateTime,KWH/hh (per half hour)\n'
        dest.write(header)
        digest.update(header)

        for entry in parent['files']:
            source = (base / entry['path']).resolve()
            if not source.is_relative_to(base):
                raise ValueError('Source escapes input directory')
            if source.stat().st_size != entry['bytes']:
                raise ValueError(f'Source size changed: {source}')

            print('READING:', source, flush=True)
            source_hash = hashlib.sha256()

            with source.open('rb') as f:
                for raw in f:
                    source_hash.update(raw)
                    row = next(csv.reader([raw.decode('utf-8-sig')]))

                    if len(row) != 4:
                        raise ValueError('Expected four-column physical CSV rows')
                    house = row[0].strip()

                    tariff = {'std': 'Std', 'tou': 'ToU'}.get(row[1].strip().lower())
                    if (house, tariff) not in wanted:
                        continue

                    line = raw if raw.endswith(b'\n') else raw + b'\n'
                    dest.write(line)
                    digest.update(line)
                    counts[tariff] += 1
                    seen.add((house, tariff))

            if source_hash.hexdigest() != entry['sha256']:
                raise ValueError(f'Source SHA-256 mismatch: {source}')

    if seen != wanted:
        raise ValueError('Some selected households were not found')

    item = {
        'path': target.name,
        'bytes': partial.stat().st_size,
        'records': sum(counts.values()),
        'headers': 1,
        'malformed_structure': 0,
        'sha256': digest.hexdigest()
    }

    data = {
        'source': parent['source'],
        'licence': parent.get('licence'),
        'files': [item],
        'bytes': item['bytes'],
        'records': item['records'],
        'fingerprint': hashlib.sha256(json.dumps([item], sort_keys=True).encode()).hexdigest(),
        'tariff_counts': dict(counts, other=0),
        'count_definition': 'physical data rows excluding the header',
        'parent_input_manifest': parent,
        'selection': {
            'method': ('smallest SHA-256(seed|tariff|LCLid), independently per tariff'),
            'seed': a.seed,
            'eligible_reference_month': a.month,
            'per_tariff': a.per_tariff,
            'households': selected,
            'rows': ('all available rows for selected households in the parent input'),
            'cleaning': ('none; retain source values, missing readings and duplicates')
        }
    }

    partial.rename(target)
    save_json(manifest, data)
    print('CREATED:', target)
    print('RECORDS:', item['records'], 'BYTES:', item['bytes'])
    print('TARIFFS:', counts)
    print('SHA-256:', item['sha256'])


def main():
    p = argparse.ArgumentParser()
    p.add_argument('action', choices=['top', 'demo'])
    p.add_argument('--run-dir', required=True)
    p.add_argument('--month', default='2013-01')
    p.add_argument('--top', type=int, default=5)
    p.add_argument('--per-tariff', type=int, default=8)
    p.add_argument('--seed', type=int, default=20261118)
    p.add_argument('--input-root', default='/input')
    p.add_argument('--output', default='/demo')

    a = p.parse_args()
    if a.top < 1 or a.per_tariff < 1:
        p.error('Counts must be positive')

    run = Path(a.run_dir)
    groups = profiles(run, a.month)
    if a.action == 'top':
        export_top(run, groups, a.month, a.top)
    else:
        make_demo(a, run, groups)


if __name__ == '__main__':
    main()