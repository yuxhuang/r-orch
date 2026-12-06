#!/usr/bin/env python3
"""Generate the public synthetic E54 corpus package.

usage: python3 -I generate.py <empty-output-dir>

Writes <out>/blobs/<sha256>, <out>/plan.tsv, <out>/plan-importer.tsv and <out>/expected-rows.tsv,
the package scripts/ci/t21-e54/verify.py and run.py read. Every document is produced here, from
synthetic recipes and public fixtures only (see README.md); nothing is read from a developer's
machine, a capture, the network, the clock or the environment.

  recipes/<family>.py  deterministic ports of the public test generators (Rust sources named in
                       each module's header and pinned by blob in recipes/rust_source_pins.tsv; the
                       two `project_with_big_task` documents of f2.py are defined there instead);
                       a recipe may produce neighbouring documents that no
                       plan row uses, which are counted and dropped below
  recipes/tail.py      synthetic engine fixtures rendered from templates + seeds (see _tail_render.py)
  fixtures/            verbatim copies of tracked public YAML files (INDEX.tsv: name, sha256, source)
  controls.tsv         the explicit-limit rows: key, document sha256, entry, variant, parameters
  expected-rows.tsv.xz the frozen expected rows, keyed like the plans (never produced from a reader run)
"""
import hashlib
import importlib
import lzma
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / 'recipes'))

FAMILIES = ['core_lib', 'e47', 'infra_lib', 'e48', 'f2', 'tail']
PUBLIC = ('shared', 'strict', 'organization', 'importer_config', 'importer_task')
IMPORTER = ('importer_check', 'importer_decode')
EXPECTED_DOCUMENTS = 85956


def die(message):
    sys.exit(f'generate.py: {message}')


def fixtures():
    index = HERE / 'fixtures' / 'INDEX.tsv'
    for line in index.read_text(encoding='utf-8').split('\n')[:-1]:
        name, sha, _source = line.split('\t')
        data = (HERE / 'fixtures' / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != sha:
            die(f'fixture {name} does not match its recorded digest')
        yield f'fixture#{name}', data


def main():
    if len(sys.argv) != 2:
        die('usage: generate.py <empty-output-dir>')
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        die('output directory is not empty')

    expected = lzma.decompress((HERE / 'expected-rows.tsv.xz').read_bytes())
    wanted = set()
    for line in expected.split(b'\n'):
        if line.startswith(b'D:'):
            wanted.add(line[2:14].decode())
    if len(wanted) != EXPECTED_DOCUMENTS:
        die(f'expectation table names {len(wanted)} documents, expected {EXPECTED_DOCUMENTS}')

    documents, extras, produced = {}, 0, 0
    sources = [(name, importlib.import_module(name).generate()) for name in FAMILIES]
    sources.append(('fixtures', fixtures()))
    for name, stream in sources:
        for _label, data in stream:
            produced += 1
            sha = hashlib.sha256(data).hexdigest()
            if sha[:12] not in wanted:
                extras += 1
                continue
            known = documents.get(sha[:12])
            if known is not None and known[0] != sha:
                die(f'two documents share the 12-character prefix {sha[:12]}')
            documents[sha[:12]] = (sha, data)
    missing = wanted - documents.keys()
    if missing:
        die(f'{len(missing)} planned documents have no recipe (first: {sorted(missing)[0]})')

    blobs = out / 'blobs'
    blobs.mkdir()
    for sha, data in documents.values():
        (blobs / sha).write_bytes(data)

    public, importer = [], []
    for sha, _data in sorted(documents.values()):
        s12 = sha[:12]
        for entry in PUBLIC:
            public.append(f'D:{s12}:{entry}\t{sha}\t{entry}\tdefault\t')
        for entry in IMPORTER:
            importer.append(f'D:{s12}:{entry}\t{sha}\t{entry}\tdefault\t')
    controls = []
    for line in (HERE / 'controls.tsv').read_text(encoding='utf-8').split('\n')[:-1]:
        key, sha, entry, variant, params = line.split('\t')
        if documents.get(sha[:12], ('',))[0] != sha:
            die(f'control {key} names a document that was not generated')
        controls.append((int(key.split(':')[1]), entry, f'{key}\t{sha}\t{entry}\t{variant}\t{params}'))
    for _n, entry, row in sorted(controls):
        (public if entry in PUBLIC else importer).append(row)

    (out / 'plan.tsv').write_text(''.join(r + '\n' for r in public), encoding='utf-8')
    (out / 'plan-importer.tsv').write_text(''.join(r + '\n' for r in importer), encoding='utf-8')
    (out / 'expected-rows.tsv').write_bytes(expected)
    print(f'documents {len(documents)}, recipe outputs {produced}, unused neighbours {extras}, '
          f'public rows {len(public)}, importer rows {len(importer)}')


if __name__ == '__main__':
    main()
