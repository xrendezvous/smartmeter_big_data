import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from event_metrics import extract


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--mode', choices=['full', 'demo'], default='full')
    p.add_argument('--partitions', type=int, default=32)
    p.add_argument('--run-id')
    p.add_argument('--no-diagnostics', action='store_true')
    p.add_argument('--discard-work', action='store_true')
    a = p.parse_args()

    if a.partitions < 1:
        p.error('--partitions must be positive')

    root = Path(os.environ.get('PROJECT_ROOT', '/project'))
    runs = Path(os.environ.get('RUNS_ROOT', '/evidence/runs'))
    events = Path(os.environ.get('EVENTS_ROOT', '/evidence/events'))

    if a.mode == 'demo':
        source = root / 'data/demo'
        manifest = source / 'manifest.json'
    else:
        source = Path(os.environ.get('INPUT_ROOT', '/input'))
        manifest = root / 'data/full_manifest.json'
    run_id = a.run_id or (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
                          + '-' + a.mode + '-' + uuid.uuid4().hex[:6])

    if Path(run_id).name != run_id or run_id in ('.', '..'):
        raise ValueError('Invalid run id')

    run = runs / run_id
    run.mkdir(parents=True, exist_ok=False)
    events.mkdir(parents=True, exist_ok=True)

    cmd = [os.environ.get('SPARK_SUBMIT', '/opt/spark/bin/spark-submit'),
        '--master', 'local[4]',
        '--driver-memory', os.environ.get('SPARK_HEAP', '6g'),
        '--conf', 'spark.eventLog.enabled=true',
        '--conf', 'spark.eventLog.compress=false',
        '--conf', 'spark.eventLog.rolling.enabled=false',
        '--conf', 'spark.eventLog.dir=' + events.resolve().as_uri(),
        '--conf', 'spark.ui.port=4040',
        '--conf', 'spark.ui.bindAddress=0.0.0.0',
        '--conf', 'spark.local.dir=' + str(run / 'scratch'),

        str(root / 'pipeline.py'),

        '--input-root', str(source),
        '--manifest', str(manifest),
        '--run-dir', str(run),
        '--mode', a.mode,
        '--partitions', str(a.partitions),
    ]
    if not a.no_diagnostics:
        cmd.append('--diagnostics')

    info = {
        'command': cmd,
        'started_utc': datetime.now(timezone.utc).isoformat(),
        'platform': platform.platform(),
        'python': sys.version,
        'cpu_count_visible': os.cpu_count(),
        'container_limit_gib': os.environ.get('PROJECT_CONTAINER_LIMIT_GIB'),
        'heap': os.environ.get('SPARK_HEAP', '6g'),
    }
    started = time.perf_counter()

    with (run / 'console.log').open('w', encoding='utf-8') as log:
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding='utf-8',
                                   errors='replace')
        for line in process.stdout:
            print(line, end='', flush=True)
            log.write(line)
        code = process.wait()

    info.update({
            'exit_code': code,
            'subprocess_wall_seconds': (time.perf_counter() - started)})
    (run / 'environment.json').write_text(json.dumps(info, indent=2), encoding='utf-8')

    metrics = None
    if (run / 'run.json').exists():
        try:
            metrics = extract(events, run)
            print(json.dumps(metrics, indent=2))
        except Exception as exc:
            print('Event-log extraction failed:', exc, file=sys.stderr)
            if code == 0:
                raise
    if code:
        raise SystemExit(code)

    if metrics is None or metrics['status'] != 'success':
        raise RuntimeError('No successful execution evidence; inspect console.log.')
    if not metrics['at_least_two_shuffles']:
        raise RuntimeError('Fewer than two nonempty business shuffle stages; inspect plans.')

    if a.discard_work and (run / 'work').exists():
        shutil.rmtree(run / 'work')
    shutil.rmtree(run / 'scratch', ignore_errors=True)
    print('RUN COMPLETE:', run)


if __name__ == '__main__':
    main()