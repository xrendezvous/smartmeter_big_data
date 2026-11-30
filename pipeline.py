import argparse
import contextlib
import csv
import inspect
import io
import json
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

DAY_KEYS = ['LCLid', 'stdorToU', 'day']
MONTH_KEYS = ['LCLid', 'stdorToU', 'year_month']
GROUP_KEYS = ['stdorToU', 'year_month']
FULL_MASK = (1 << 48) - 1


def save_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')


def clean_rows(raw, keep_valid_raw=False):
    df = raw.withColumn('raw_line', F.regexp_replace('value', '^\ufeff', '')).drop('value')
    schema = 'house_raw STRING, tariff_raw STRING, time_raw STRING, energy_raw STRING, _corrupt_record STRING'

    df = df.withColumn('parsed', F.from_csv('raw_line', schema,
                        {'mode': 'PERMISSIVE', 'columnNameOfCorruptRecord': '_corrupt_record',
                         'ignoreLeadingWhiteSpace': 'false', 'ignoreTrailingWhiteSpace': 'false'}))

    df = df.select('*', 'parsed.*').drop('parsed')
    df = (df.withColumn('LCLid', F.trim('house_raw')).withColumn('tariff_lower', F.lower(F.trim('tariff_raw')))
          .withColumn('stdorToU', F.when(F.col('tariff_lower') == 'std', 'Std')
                      .when(F.col('tariff_lower') == 'tou', 'ToU'))
          .withColumn('time_text', F.trim('time_raw'))
          .withColumn('energy_text', F.trim('energy_raw'))
          .withColumn('timestamp_end', F.try_to_timestamp('time_text', F.lit('yyyy-MM-dd HH:mm:ss[.SSSSSSSSS]')))
          .withColumn('kwh', F.expr('try_cast(energy_text as decimal(20,9))')))

    header = ((F.col('LCLid') == 'LCLid') & (F.trim('tariff_raw') == 'stdorToU') &
              (F.col('time_text') == 'DateTime') & (F.col('energy_text') == 'KWH/hh (per half hour)'))

    missing_energy = F.col('energy_text').isNull() | F.lower('energy_text').isin('', 'null', 'nan', 'na')

    off_grid = ((F.minute('timestamp_end') % 30 != 0) |
                (F.expr('unix_micros(timestamp_end) % 60000000') != 0) |
                F.col('time_text').rlike('\\.[0-9]*[1-9][0-9]*$'))

    reason = (F.when(header, 'header')
              .when(F.length(F.trim('raw_line')) == 0, 'blank_row')
              .when(F.col('_corrupt_record').isNotNull() | (F.size(F.split('raw_line', ',', -1)) != 4), 'bad_structure')
              .when(F.col('LCLid').isNull() | ~F.col('LCLid').rlike('^MAC[0-9]{6}$'), 'bad_household')
              .when(F.col('stdorToU').isNull(), 'bad_tariff')
              .when(F.col('timestamp_end').isNull(), 'bad_timestamp')
              .when(off_grid, 'off_half_hour_grid')
              .when(missing_energy, 'missing_energy')
              .when(~F.col('energy_text').rlike('^[+-]?[0-9]+(?:\\.[0-9]{1,9})?$') | F.col('kwh').isNull(), 'bad_energy')
              .when(F.col('kwh') < 0, 'negative_energy').otherwise('ok'))

    changed = ((F.col('house_raw') != F.col('LCLid')) | (F.col('tariff_raw') != F.col('stdorToU')) |
               (F.col('time_raw') != F.col('time_text')) | (F.col('energy_raw') != F.col('energy_text')))

    df = (df.withColumn('reason', reason).withColumn('normalized', F.coalesce(changed, F.lit(False)))
          .withColumn('interval_start', F.expr('timestamp_end - INTERVAL 30 MINUTES'))
          .withColumn('day', F.to_date('interval_start'))
          .withColumn('slot', F.hour('interval_start') * 2 + F.minute('interval_start') / 30)
          .withColumn('slot', F.col('slot').cast('int')))

    original = F.col('raw_line') if keep_valid_raw else F.when(F.col('reason') != 'ok', F.col('raw_line'))

    return df.select('LCLid', 'stdorToU', 'day', 'slot', 'kwh', 'reason', 'normalized', 'source_file',
                     original.alias('raw_line'))


def daily_profile(clean):
    df = clean.filter(F.col('reason') == 'ok').groupBy(*DAY_KEYS).agg(F.count('*').alias('interval_count'),
                                                                      F.sum('kwh').alias('daily_kwh'),
        F.sum(F.when(F.col('slot').between(34, 41), F.col('kwh')).otherwise(F.lit(0))).alias('evening_kwh'),
        F.expr('bit_or(shiftleft(CAST(1 AS BIGINT), slot))').alias('slot_mask'))

    df = (df.withColumn('distinct_slots', F.bit_count('slot_mask'))
          .withColumn('duplicate_slots', F.col('interval_count') - F.col('distinct_slots'))
          .withColumn('day_status', F.when(F.col('duplicate_slots') > 0, 'duplicate_slots')
                      .when(F.col('slot_mask') != FULL_MASK, 'incomplete')
                      .when(F.col('daily_kwh') == 0, 'zero_day').otherwise('valid'))
          .withColumn('evening_share', F.when(F.col('day_status') == 'valid',
                                             F.col('evening_kwh').cast('double') / F.col('daily_kwh').cast('double')))
          .withColumn('year_month', F.date_format('day', 'yyyy-MM')))

    return df


def monthly_profile(daily, min_days=20):

    return (daily.filter(F.col('day_status') == 'valid').groupBy(*MONTH_KEYS).agg(
        F.count('*').alias('valid_days'), F.avg('evening_share').alias('mean_evening_share'),
        F.stddev_pop('evening_share').alias('stddev_evening_share'),
        F.avg((F.col('evening_share') > 0.5).cast('double')).alias('high_evening_day_fraction'))
        .withColumn('eligible_for_group', F.col('valid_days') >= min_days))


def group_comparison(monthly):

    return (monthly.filter('eligible_for_group').groupBy(*GROUP_KEYS).agg(F.count('*').alias('households'),
                                                                          F.avg('mean_evening_share').alias('mean_household_share'),
        F.percentile('mean_evening_share', [0.5, 0.9]).alias('share_percentiles'),
        F.avg('high_evening_day_fraction').alias('mean_high_day_fraction'))
        .withColumn('median_household_share', F.col('share_percentiles')[0])
        .withColumn('p90_household_share', F.col('share_percentiles')[1])
        .withColumn('dtou_experiment_year', F.substring('year_month', 1, 4) == '2013').drop('share_percentiles'))


def write_phase(spark, df, name, output, run, function):
    spark.sparkContext.setJobGroup('pipeline:' + name, name + ' ' + function.__name__)
    buf = io.StringIO()

    with contextlib.redirect_stdout(buf):
        df.explain(mode='formatted')

    (run / 'plans' / (name + '.txt')).write_text(buf.getvalue(), encoding='utf-8')
    t = time.perf_counter()
    df.write.mode('errorifexists').parquet(str(output))

    return {'phase': name, 'seconds': time.perf_counter() - t,
            'code': 'pipeline.py:' + str(inspect.getsourcelines(function)[1]),
            'function': function.__name__, 'output': str(output)}


def key_distribution(df, keys):
    frequencies = df.groupBy(*keys).count()
    summary = frequencies.agg(F.count('*').alias('distinct_keys'), F.sum('count').alias('input_records'),
                              F.percentile('count', 0.5).alias('median_key_frequency')).first().asDict()

    top = [x.asDict() for x in frequencies.orderBy(F.desc('count'), *keys).limit(10).collect()]
    total = summary['input_records'] or 0

    summary.update({'top_10': top, 'most_frequent_key': top[0] if top else None,
                    'top_10_share': sum(x['count'] for x in top) / total if total else None,
                    'definition': 'logical input records per business key, before partial aggregation'})
    return summary


def diagnostics(spark, clean, daily, monthly, run, raw):
    sc = spark.sparkContext
    sc.setJobGroup('diagnostic:quality', 'Quality counters and examples; excluded from benchmark')
    statuses = clean.groupBy('reason').agg(F.count('*').alias('rows'),
                    F.sum(F.col('normalized').cast('long')).alias('normalized_rows')).collect()

    quality = {'row_statuses': [x.asDict() for x in statuses],
               'valid_zero_readings': clean.filter((F.col('reason') == 'ok') & (F.col('kwh') == 0)).count(),
               'day_statuses': [x.asDict() for x in daily.groupBy('day_status').count().collect()],
               'day_flags': daily.agg(F.sum((F.col('distinct_slots') < 48).cast('long')).alias('incomplete_days'),
                       F.sum((F.col('duplicate_slots') > 0).cast('long')).alias('days_with_duplicates'),
                       F.sum((F.col('daily_kwh') == 0).cast('long')).alias('zero_sum_days')).first().asDict(),
               'monthly_coverage': [x.asDict() for x in monthly.groupBy('eligible_for_group').count().collect()]}

    examples = {}
    for row in statuses:
        if row.reason not in ('ok', 'header'):
            examples[row.reason] = [r.asDict() for r in clean.filter(F.col('reason') == row.reason)
                                   .select('source_file', 'raw_line').limit(5).collect()]

    quality['rejected_examples'] = examples
    quality['normalized_examples'] = [x.asDict() for x in clean_rows(raw, keep_valid_raw=True)
        .filter("reason = 'ok' AND normalized").limit(5).collect()]
    quality['invalid_day_examples'] = [x.asDict() for x in daily.filter("day_status != 'valid'").limit(10).collect()]
    save_json(run / 'quality.json', quality)

    clean.filter(~F.col('reason').isin('ok', 'header')).select('reason', 'source_file', 'raw_line')\
         .write.mode('errorifexists').json(str(run / 'rejected_rows'))

    profiles = {}
    for phase, df, keys in [('P1', clean.filter("reason = 'ok'"), DAY_KEYS),
                             ('P2', daily.filter("day_status = 'valid'"), MONTH_KEYS),
                             ('P3', monthly.filter('eligible_for_group'), GROUP_KEYS)]:
        sc.setJobGroup('diagnostic:keys:' + phase, 'Input key distribution ' + phase)
        profiles[phase] = key_distribution(df, keys)

    save_json(run / 'key_distributions.json', profiles)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--input-root', required=True)
    p.add_argument('--manifest', required=True)
    p.add_argument('--run-dir', required=True)
    p.add_argument('--partitions', type=int, default=32)
    p.add_argument('--diagnostics', action='store_true')
    p.add_argument('--mode', choices=['full', 'demo'], default='full')
    a = p.parse_args()

    run = Path(a.run_dir)
    (run / 'plans').mkdir(parents=True, exist_ok=True)
    manifest = json.loads(Path(a.manifest).read_text(encoding='utf-8'))

    if a.mode == 'full' and (manifest['bytes'] < 2_000_000_000 or manifest['records'] < 10_000_000):
        raise ValueError('Full mode requires >=2 GB uncompressed AND >=10 million data records.')

    sources = []
    for entry in manifest['files']:
        f = (Path(a.input_root) / entry['path']).resolve()
        if not f.is_relative_to(Path(a.input_root).resolve()):
            raise ValueError('Manifest path escapes input directory')
        if f.stat().st_size != entry['bytes']:
            raise ValueError(f'Input changed after preparation: {f}; prepare again')

        sources.append(str(f))

    spark = (SparkSession.builder.appName('smartmeter-' + run.name)
             .config('spark.sql.shuffle.partitions', a.partitions)
             .config('spark.sql.adaptive.enabled', 'false')
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.files.maxPartitionBytes', 128 * 1024 * 1024)
             .config('spark.sql.parquet.compression.codec', 'snappy').getOrCreate())

    spark.sparkContext.setLogLevel('WARN')
    metadata = {'application_id': spark.sparkContext.applicationId, 'spark_version': spark.version,
                'mode': a.mode, 'input_manifest': manifest, 'partitions': a.partitions,
                'master': spark.sparkContext.master, 'aqe': False, 'min_days': 20,
                'timezone': 'UTC (GMT), timestamp is interval end', 'phases': [], 'status': 'running'}

    save_json(run / 'run.json', metadata)

    try:
        started = time.perf_counter()
        spark.sparkContext.setJobGroup('pipeline:P0', 'P0 validation')
        raw = spark.read.text(sources).withColumn('source_file', F.input_file_name())
        p0 = clean_rows(raw)
        metadata['phases'].append(write_phase(spark, p0, 'P0', run / 'work/validated', run, clean_rows))

        spark.sparkContext.setJobGroup('pipeline:P1', 'P1 daily profile')
        clean = spark.read.parquet(str(run / 'work/validated'))
        p1 = daily_profile(clean)
        metadata['phases'].append(write_phase(spark, p1, 'P1', run / 'work/daily', run, daily_profile))

        spark.sparkContext.setJobGroup('pipeline:P2', 'P2 monthly profile')
        daily = spark.read.parquet(str(run / 'work/daily'))
        p2 = monthly_profile(daily)
        metadata['phases'].append(write_phase(spark, p2, 'P2', run / 'results/monthly', run, monthly_profile))

        spark.sparkContext.setJobGroup('pipeline:P3', 'P3 tariff comparison')
        monthly = spark.read.parquet(str(run / 'results/monthly'))
        p3 = group_comparison(monthly)
        metadata['phases'].append(write_phase(spark, p3, 'P3', run / 'results/groups', run, group_comparison))

        metadata['core_seconds'] = time.perf_counter() - started

        spark.sparkContext.setJobGroup('diagnostic:export', 'Export small group summary')
        result = spark.read.parquet(str(run / 'results/groups')).orderBy(*GROUP_KEYS)
        rows = [x.asDict() for x in result.collect()]

        tariffs_by_month = {}
        for row in rows:
            month = row['year_month']
            if month.startswith('2013-'):
                tariffs_by_month.setdefault(month, set()).add(row['stdorToU'])

        has_comparable_month = any({'Std', 'ToU'}.issubset(tariffs)
            for tariffs in tariffs_by_month.values())

        if not has_comparable_month:
            raise ValueError('No common month in 2013 contains eligible households '
                'from both Std and ToU after data-quality filtering.')

        with (run / 'groups.csv').open('w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=result.columns)
            writer.writeheader()
            writer.writerows(rows)

        if a.diagnostics:
            diagnostics(spark, clean, daily, monthly, run, raw)
        metadata['status'] = 'success'
    except Exception as exc:
        metadata['status'] = 'failed'
        metadata['error'] = repr(exc)
        raise
    finally:
        save_json(run / 'run.json', metadata)
        spark.stop()


if __name__ == '__main__':
    main()
