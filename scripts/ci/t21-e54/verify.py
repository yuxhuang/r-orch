#!/usr/bin/env python3
"""Validate the frozen E54 package and classify exact keyed replay differences.

No result may train expectations. Only the frozen manifest supplies expected rows.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys

CONTRACT = json.loads(Path(__file__).with_name('contract.json').read_text())
ENTRIES = {'shared', 'strict', 'organization', 'importer_config', 'importer_task',
           'importer_check', 'importer_decode'}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_rows(path, columns):
    result = {}
    with path.open(encoding='utf-8') as stream:
        for number, line in enumerate(stream, 1):
            fields = line.removesuffix('\n').split('\t')
            require(len(fields) == columns, f'{path.name}: malformed row {number}')
            require(fields[0] not in result, f'{path.name}: duplicate row {number}')
            result[fields[0]] = fields[1:]
    return result


def package(root):
    for name, expected in CONTRACT['files'].items():
        require(hashlib.sha256((root / name).read_bytes()).hexdigest() == expected,
                f'{name}: frozen contract digest mismatch')
    public = read_rows(root / 'plan.tsv', 5)
    importer = read_rows(root / 'plan-importer.tsv', 5)
    require(not public.keys() & importer.keys(), 'plan keys overlap')
    require(len(public) == CONTRACT['public_rows'], 'public coverage mismatch')
    require(len(importer) == CONTRACT['importer_rows'], 'importer coverage mismatch')
    plans = public | importer
    require(len(plans) == CONTRACT['rows'], 'total coverage mismatch')
    defaults, controls, documents = Counter(), Counter(), set()
    for key, (blob, entry, variant, params) in plans.items():
        require(re.fullmatch('[0-9a-f]{64}', blob), 'invalid blob identity')
        require(entry in ENTRIES, 'unknown reader entry')
        documents.add(blob)
        if key.startswith('D:'):
            require(key == f'D:{blob[:12]}:{entry}' and variant == 'default' and not params,
                    'invalid default key')
            defaults[entry] += 1
        else:
            require(key.startswith('C:'), 'unknown key kind')
            controls[f'{entry}.{variant}'] += 1
    require(defaults == Counter({e: CONTRACT['defaults_per_entry'] for e in ENTRIES}),
            'default entry coverage mismatch')
    require(controls == Counter(CONTRACT['controls']), 'control coverage mismatch')
    require(len(documents) == CONTRACT['documents'], 'document coverage mismatch')
    paths = list((root / 'blobs').iterdir())
    require({p.name for p in paths} == documents, 'blob coverage mismatch')
    for path in paths:
        require(not path.is_symlink() and path.is_file(), 'invalid blob file')
        data = path.read_bytes()
        require(hashlib.sha256(data).hexdigest() == path.name, 'blob content mismatch')
        # Defence in depth, not proof of synthetic provenance. The package must
        # separately document source recipes; never ingest a private capture.
        require(not re.search(rb'/(?:home|data|Users|private)/', data),
                'private absolute path in corpus; regenerate from synthetic recipes')
    expected = read_rows(root / 'expected-rows.tsv', 8)
    require(expected.keys() == plans.keys(), 'expected key coverage mismatch')
    return {key: fields[1:] for key, fields in expected.items()}


def compare(expected, actual):
    counts = Counter()
    differences = []
    for key in sorted(expected.keys() | actual.keys()):
        if key not in actual:
            kind = 'missing'
        elif key not in expected:
            kind = 'unexpected'
        elif actual[key][0] == 'panic':
            kind = 'panic'
        elif actual[key][0] != expected[key][0]:
            kind = 'admission'
        elif actual[key][4] != expected[key][4]:
            kind = 'value'
        elif actual[key] != expected[key]:
            kind = 'diagnostic'
        else:
            continue
        counts[kind] += 1
        # Content-free report: actual parser messages can contain document bytes.
        differences.append({'key': key, 'class': kind})
    return {'expected_rows': len(expected), 'actual_rows': len(actual),
            'classes': dict(counts), 'differences': differences,
            'pass': not differences}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('corpus', type=Path)
    parser.add_argument('--results', type=Path)
    parser.add_argument('--report', type=Path, required=True)
    args = parser.parse_args()
    try:
        expected = package(args.corpus)
        if args.results:
            actual = read_rows(args.results, 7)
            for row in actual.values():
                require(row[0] in {'accept', 'refuse', 'panic'}, 'invalid result status')
            report = compare(expected, actual)
        else:
            report = {'pass': True, 'expected_rows': len(expected), 'package': 'verified'}
    except (ValueError, OSError, UnicodeError) as error:
        report = {'pass': False, 'classes': {'package_or_coverage': 1}, 'error': str(error)}
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({k: v for k, v in report.items() if k != 'differences'}))
    return 0 if report['pass'] else 1


if __name__ == '__main__':
    sys.exit(main())
