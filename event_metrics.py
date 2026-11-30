import argparse
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path

COUNTERS = ['input_bytes', 'input_records', 'shuffle_read_bytes', 'shuffle_read_records',
            'shuffle_write_bytes', 'shuffle_write_records', 'memory_spill_bytes', 'disk_spill_bytes',
            'executor_ms', 'gc_ms']


def dump_csv(path, rows, fields=None):
    if not fields:
        fields = list(rows[0]) if rows else ['empty']
    with path.open('w', encoding='utf-8', newline='') as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def log_files(root, app_id):
    matches = sorted(Path(root).glob('*' + app_id + '*'))
    files = []
    for path in matches:
        if path.is_dir():
            files.extend(sorted(p for p in path.glob('events*') if p.is_file()))
        elif not path.name.startswith('.'):
            files.append(path)
    return files


def extract(event_root, run_dir):
    run = Path(run_dir)
    meta = json.loads((run / 'run.json').read_text(encoding='utf-8'))
    files = log_files(event_root, meta['application_id'])
    if not files:
        raise ValueError(f'No event log for {meta["application_id"]} in {event_root}')

    groups, stage_info, completed, tasks, sql_plans = defaultdict(set), {}, set(), [], []
    job_failures, properties = [], {}

    for file in files:
        with (file.open(encoding='utf-8') as f):
            for line in f:
                e = json.loads(line)
                kind = e.get('Event', '')
                if kind == 'SparkListenerJobStart':
                    group = (e.get('Properties') or {}).get('spark.jobGroup.id', 'unclassified')

                    for sid in e['Stage IDs']:
                        groups[sid].add(group)
                elif kind in ('SparkListenerStageSubmitted', 'SparkListenerStageCompleted'):
                    s = e['Stage Info']
                    key = (s['Stage ID'], s.get('Stage Attempt ID', 0))
                    stage_info[key] = s

                    if kind == 'SparkListenerStageCompleted' and not s.get('Failure Reason'):
                        completed.add(key)
                elif kind == 'SparkListenerTaskEnd':
                    t, m = e['Task Info'], e.get('Task Metrics') or {}
                    im = m.get('Input Metrics', {})
                    sr = m.get('Shuffle Read Metrics', {})
                    sw = m.get('Shuffle Write Metrics', {})

                    tasks.append({'stage_id': e['Stage ID'], 'stage_attempt': e.get('Stage Attempt ID', 0),
                        'partition': t['Index'], 'task_id': t['Task ID'], 'task_attempt': t.get('Attempt', 0),
                        'success': e.get('Task End Reason', {}).get('Reason') == 'Success',
                        'task_type': e.get('Task Type'), 'duration_ms': t['Finish Time'] - t['Launch Time'],
                        'input_bytes': im.get('Bytes Read', 0), 'input_records': im.get('Records Read', 0),
                        'shuffle_read_bytes': sr.get('Remote Bytes Read', 0) + sr.get('Local Bytes Read', 0),
                        'shuffle_read_records': sr.get('Total Records Read', 0),
                        'shuffle_write_bytes': sw.get('Shuffle Bytes Written', 0),
                        'shuffle_write_records': sw.get('Shuffle Records Written', 0),
                        'memory_spill_bytes': m.get('Memory Bytes Spilled', 0),
                        'disk_spill_bytes': m.get('Disk Bytes Spilled', 0),
                        'executor_ms': m.get('Executor Run Time', 0), 'gc_ms': m.get('JVM GC Time', 0)})

                elif kind == 'SparkListenerJobEnd' and e.get('Job Result', {}).get('Result') != 'JobSucceeded':
                    job_failures.append(e)
                elif kind == 'SparkListenerEnvironmentUpdate':
                    properties = e.get('Spark Properties', {})
                elif kind.endswith('SparkListenerSQLExecutionStart'):
                    sql_plans.append({k: e.get(k) for k in ['executionId', 'description', 'physicalPlanDescription']})

    latest = {}
    for sid, attempt in completed:
        latest[sid] = max(latest.get(sid, -1), attempt)

    winners = {}

    for t in tasks:
        if t['success'] and latest.get(t['stage_id']) == t['stage_attempt']:
            key = (t['stage_id'], t['partition'])
            if key not in winners or t['task_id'] < winners[key]['task_id']:
                winners[key] = t

    chosen_ids = {t['task_id'] for t in winners.values()}
    for t in tasks:
        t['job_groups'] = '|'.join(sorted(groups[t['stage_id']]))
        t['included_successful_work'] = t['task_id'] in chosen_ids

    dump_csv(run / 'tasks_all.csv', tasks)
    stages = []
    for sid, attempt in sorted(latest.items()):
        ts = [t for t in winners.values() if t['stage_id'] == sid]
        main_groups = sorted(g for g in groups[sid] if g.startswith('pipeline:'))
        if len(main_groups) > 1:
            raise ValueError(f'Stage {sid} shared by main phases; attribution requires manual review')

        s = stage_info[(sid, attempt)]
        row = {'stage_id': sid, 'stage_attempt': attempt, 'phase': main_groups[0].split(':')[1]
        if main_groups else 'diagnostic',
               'job_groups': '|'.join(sorted(groups[sid])), 'stage_name': s['Stage Name'],
               'planned_tasks': s['Number of Tasks'], 'successful_tasks': len(ts),
               'is_shuffle_map': any(t['task_type'] == 'ShuffleMapTask' for t in ts)}

        for c in COUNTERS:
            row[c] = sum(t[c] for t in ts)

        for c in ['duration_ms', 'shuffle_read_bytes', 'shuffle_read_records', 'input_bytes']:
            vals = [t[c] for t in ts]
            med = statistics.median(vals) if vals else 0

            row[c + '_median'] = med
            row[c + '_max'] = max(vals, default=0)
            row[c + '_max_over_median'] = max(vals) / med if med else None
            positive = [v for v in vals if v > 0]
            row[c + '_nonzero_tasks'] = len(positive)
            row[c + '_nonzero_median'] = statistics.median(positive) if positive else 0

        stages.append(row)

    dump_csv(run / 'stages.csv', stages)
    phase_rows = []
    for p in meta['phases']:
        ss = [s for s in stages if s['phase'] == p['phase']]
        phase_rows.append({'phase': p['phase'], 'code': p['code'], 'function': p['function'],
                           'action_seconds': p['seconds'], 'stage_ids': ';'.join(str(s['stage_id']) for s in ss),
                           'shuffle_map_stage_ids': ';'.join(str(s['stage_id']) for s in ss if s['is_shuffle_map']),
                           **{c: sum(s[c] for s in ss) for c in COUNTERS}})

    dump_csv(run / 'phase_map.csv', phase_rows)

    main_stages = [s for s in stages if s['phase'] != 'diagnostic']
    shuffle_stages = [s['stage_id'] for s in main_stages if s['is_shuffle_map'] and s['shuffle_write_records'] > 0]

    totals = {c: sum(s[c] for s in main_stages) for c in COUNTERS}
    main_task_attempts = [t for t in tasks if any(g.startswith('pipeline:') for g in groups[t['stage_id']])]
    totals['all_attempts_main'] = {c: sum(t[c] for t in main_task_attempts) for c in COUNTERS}
    totals.update({'application_id': meta['application_id'], 'core_seconds': meta.get('core_seconds'),
                  'partitions': meta['partitions'], 'mode': meta['mode'],
                  'input_fingerprint': meta['input_manifest']['fingerprint'],
                  'source_bytes': meta['input_manifest']['bytes'], 'source_records': meta['input_manifest']['records'],
                  'main_shuffle_map_stages': shuffle_stages, 'at_least_two_shuffles': len(shuffle_stages) >= 2,
                  'job_failures': len(job_failures), 'failed_or_superseded_task_attempts': len(tasks) - len(winners),
                  'event_files': [str(f) for f in files], 'status': meta['status']})

    for name, value in [('metrics.json', totals), ('spark_properties.json', properties), ('sql_plans.json', sql_plans)]:
        (run / name).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')
    return totals


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--events', required=True)
    p.add_argument('--run', required=True)
    a = p.parse_args()
    print(json.dumps(extract(a.events, a.run), indent=2))
