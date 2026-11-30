import argparse
import csv
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from data_prep import prepare, save_json

ROOT = Path(__file__).resolve().parent
EVIDENCE = ROOT / 'evidence'
RUNS = EVIDENCE / 'runs'
EVENTS = EVIDENCE / 'events'


def command(args, env, capture=False):
    print('>', subprocess.list2cmdline(args), flush=True)
    return subprocess.run(args, cwd=ROOT, env=env, check=True, text=True, encoding='utf-8', errors='replace',
                          capture_output=capture)


def docker(args, env, capture=False):
    return command(['docker', 'compose'] + args, env, capture)


def check_input(env, verify_hash=False):
    settings = ROOT / 'local_settings.json'
    mf = ROOT / 'data/full_manifest.json'

    if not settings.exists() or not mf.exists():
        raise ValueError('First run: python run_file.py prepare --input "data\\your_file.csv"')

    base = Path(json.loads(settings.read_text(encoding='utf-8'))['input_directory']).resolve()
    manifest = json.loads(mf.read_text(encoding='utf-8'))
    required = ('files', 'bytes', 'records', 'fingerprint')
    if not all(k in manifest for k in required):
        raise ValueError('Incompatible manifest; run prepare once.')

    if (manifest['bytes'] < 2_000_000_000 or manifest['records'] < 10_000_000):
        raise ValueError('Input must have >=2 GB uncompressed AND >=10 million records.')
    if not manifest['files']:
        raise ValueError('Manifest contains no files.')

    tariff_counts = manifest.get('tariff_counts', {})
    missing_tariffs = [tariff for tariff in ('Std', 'ToU') if tariff_counts.get(tariff, 0) <= 0]
    if missing_tariffs:
        raise ValueError('Input must contain both tariff groups. Missing: ' + ', '.join(missing_tariffs)
            + '. Rebuild the subset from the original dataset and run prepare.')

    for item in manifest['files']:
        path = (base / item['path']).resolve()
        if not path.is_relative_to(base):
            raise ValueError('Manifest path escapes input directory.')

        if path.stat().st_size != item['bytes']:
            raise ValueError(f'Input size changed: {path}; run prepare again.')

        if verify_hash:
            print('Verify SHA-256:', path.name, flush=True)
            with path.open('rb') as f:
                digest = hashlib.file_digest(f, 'sha256').hexdigest()
            if digest != item['sha256']:
                raise ValueError(f'Input checksum changed: {path}; run prepare again.')

    env['DATA_DIR'] = str(base)
    return manifest


def capture_environment(folder, env):
    commands = [('docker-version.txt', ['docker', 'version']), ('docker-info.txt', ['docker', 'info']),
        ('compose-version.txt', ['docker', 'compose', 'version'])]

    for name, args in commands:
        result = command(args, env, capture=True)
        (folder / name).write_text(result.stdout + result.stderr, encoding='utf-8')

    save_json(folder / 'host.json',
        {
            'platform': platform.platform(),
            'python': sys.version,
            'logical_cpus': os.cpu_count(),
            'utc': datetime.now(timezone.utc).isoformat(),
        })


def launch(partitions, env, run_id, diagnostics=True, discard=False):
    args = ['run', '--rm', '--no-deps', '--service-ports', 'spark', '--mode', 'full', '--partitions', str(partitions),
            '--run-id', run_id]

    if not diagnostics:
        args.append('--no-diagnostics')
    if discard:
        args.append('--discard-work')
    docker(args, env)
    return RUNS / run_id


def compare_groups(first, second):
    def read(path):
        with (path / 'groups.csv').open(encoding='utf-8') as f:
            return {
                (r['stdorToU'], r['year_month']): r
                for r in csv.DictReader(f)}

    left = read(first)
    right = read(second)
    if left.keys() != right.keys():
        raise ValueError('Experiment changed the result keys.')

    categorical = ('stdorToU', 'year_month', 'dtou_experiment_year')
    for key, a in left.items():
        b = right[key]
        for col in a:
            if col in categorical:
                if a[col] != b[col]:
                    raise ValueError('Experiment changed a categorical result.')

            elif not math.isclose(float(a[col]), float(b[col]), rel_tol=1e-10, abs_tol=1e-12):
                raise ValueError(f'Result mismatch: {key}, {col}')


def experiment(env, manifest):
    ident = (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:6])
    folder = RUNS / ('experiment-' + ident)
    folder.mkdir()
    capture_environment(folder, env)

    protocol = {
        'sole_variable': 'spark.sql.shuffle.partitions',
        'variants': {'A': 32, 'B': 128},
        'warmups': ['A', 'B'],
        'measured_order': ['A', 'B', 'B', 'A', 'A', 'B'],
        'cache_policy': ('fresh JVM each run; no Spark cache; OS/WSL page cache not cleared'),
        'input_manifest': manifest,
        'hypothesis': ('T128/T32 >=1.15; shuffle-write difference <=10%; input-bytes difference <=5%'),
    }
    save_json(folder / 'protocol.json', protocol)

    rows = []
    baseline = None
    fields = ['partitions', 'core_seconds', 'input_bytes', 'shuffle_read_bytes', 'shuffle_write_bytes',
              'disk_spill_bytes', 'failed_or_superseded_task_attempts']
    order = (protocol['warmups'] + protocol['measured_order'])

    for index, variant in enumerate(order):
        warmup = index < 2
        rid = (f'{ident}-{index:02d}-{variant}-' + ('warmup' if warmup else 'measured'))
        partitions = protocol['variants'][variant]

        path = launch(partitions, env, rid, diagnostics=False, discard=True)
        metrics = json.loads((path / 'metrics.json').read_text(encoding='utf-8'))

        if (not metrics['at_least_two_shuffles'] or metrics['job_failures'] or metrics['status'] != 'success'):
            raise ValueError(f'Invalid experiment run: {rid}')

        if (metrics['input_fingerprint'] != manifest['fingerprint'] or metrics['partitions'] != partitions):
            raise ValueError(f'Input or configuration mismatch: {rid}')

        if baseline is not None:
            compare_groups(baseline, path)
        else:
            baseline = path

        rows.append(
            {
                'run_id': rid,
                'variant': variant,
                'warmup': warmup,
                **{k: metrics[k] for k in fields},
            }
        )
        save_json(folder / 'all_runs.json', rows)
        with (folder / 'all_runs.csv').open('w', encoding='utf-8', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    measured_fields = ['core_seconds', 'input_bytes', 'shuffle_read_bytes', 'shuffle_write_bytes',
                       'disk_spill_bytes']
    medians = {}

    for variant in ('A', 'B'):
        selected = [row for row in rows if row['variant'] == variant and not row['warmup']]
        medians[variant] = {
            key: statistics.median(row[key] for row in selected) for key in measured_fields
        }

    ratio = (medians['B']['core_seconds'] / medians['A']['core_seconds'])
    shuffle_delta = abs(medians['B']['shuffle_write_bytes'] / medians['A']['shuffle_write_bytes'] - 1)
    input_delta = abs(medians['B']['input_bytes'] / medians['A']['input_bytes'] - 1)

    save_json(folder / 'comparison.json',
        {
            'medians': medians,
            'time_ratio_B_over_A': ratio,
            'shuffle_write_relative_difference': shuffle_delta,
            'input_relative_difference': input_delta,
            'time_hypothesis_confirmed': ratio >= 1.15,
            'shuffle_hypothesis_confirmed': shuffle_delta <= .10,
            'input_hypothesis_confirmed': input_delta <= .05,
            'results_equivalent_with_tolerance': True,
        },
    )
    print('EXPERIMENT COMPLETE:', folder)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('action',
                   choices=['prepare', 'full', 'experiment', 'history', 'stop', 'verify'])
    p.add_argument('--input')
    p.add_argument('--partitions', type=int, default=32)
    a = p.parse_args()

    if a.partitions < 1:
        p.error('--partitions must be positive')
    if a.action == 'prepare':
        if not a.input:
            p.error('prepare requires --input pointing to one CSV')
        prepare(a.input)
        return

    env = os.environ.copy()
    RUNS.mkdir(parents=True, exist_ok=True)
    EVENTS.mkdir(parents=True, exist_ok=True)

    if a.action == 'stop':
        docker(['down'], env)
        return
    if a.action == 'history':
        docker(['up', '-d', 'history'], env)
        print('http://localhost:18080')
        return

    manifest = check_input(env, verify_hash=True)
    if a.action == 'verify':
        print('Input checksums match.')
        return

    docker(['up', '-d', 'history'], env)
    if a.action == 'experiment':
        experiment(env, manifest)
    else:
        rid = (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-full-' + uuid.uuid4().hex[:6])
        path = launch(a.partitions, env, rid)
        capture_environment(path, env)
        print('Results:', path)
        print('History Server: http://localhost:18080')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, FileNotFoundError, KeyError, subprocess.CalledProcessError) as e:
        print('ERROR:', e, file=sys.stderr)
        raise SystemExit(1)