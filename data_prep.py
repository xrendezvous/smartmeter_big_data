import argparse
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
HEADER = ['LCLid', 'stdorToU', 'DateTime', 'KWH/hh (per half hour)',]
SOURCE = (
    'https://data.london.gov.uk/dataset/'
    'smartmeter-energy-consumption-data-in-london-households-vqm0d'
)


def save_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def prepare(source):
    source = Path(source).expanduser().resolve()
    if not source.is_file() or source.suffix.lower() != '.csv':
        raise ValueError('Specify one existing CSV file, not a directory.')

    before = source.stat()
    sha = hashlib.sha256()
    records = 0
    headers = 0
    malformed = 0
    scanned_bytes = 0
    tariffs = {'Std': 0, 'ToU': 0, 'other': 0}
    print('Reading existing CSV:', source, flush=True)

    with source.open('rb') as src:
        for raw in src:
            sha.update(raw)
            scanned_bytes += len(raw)

            line = raw.decode('utf-8-sig', errors='strict').rstrip('\r\n')
            try:
                fields = next(csv.reader([line], strict=True))
            except (csv.Error, StopIteration):
                fields = []

            trimmed = [x.strip() for x in fields]
            if trimmed == HEADER:
                headers += 1
                continue

            records += 1
            if len(fields) != 4:
                malformed += 1
            else:
                tariff = {'std': 'Std', 'tou': 'ToU'}.get(trimmed[1].lower(), 'other')
                tariffs[tariff] += 1

            if records % 5_000_000 == 0:
                print(f'Counted {records:,} rows; read {scanned_bytes / 2**30:.2f} GiB', flush=True)

    after = source.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError('CSV changed while reading; run prepare again.')
    if not headers:
        raise ValueError('Expected original four-column CSV header.')

    entry = {
        'path': source.name,
        'bytes': scanned_bytes,
        'records': records,
        'headers': headers,
        'malformed_structure': malformed,
        'sha256': sha.hexdigest(),
    }
    entries = [entry]

    fingerprint = hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()

    manifest = {
        'source': SOURCE,
        'licence': ('Creative Commons Attribution; UK Power Networks'),
        'files': entries,
        'bytes': scanned_bytes,
        'records': records,
        'fingerprint': fingerprint,
        'tariff_counts': tariffs,
        'count_definition': ('physical data rows excluding headers; malformed/blank rows included'),
    }

    save_json(ROOT / 'data/full_manifest.json', manifest)
    save_json(ROOT / 'local_settings.json', {'input_directory': str(source.parent)})
    print(json.dumps(manifest, indent=2, ensure_ascii=False))
    print('CSV unchanged. No sample or synthetic data created.')

    return manifest


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    args = parser.parse_args()
    prepare(args.input)