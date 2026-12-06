#!/usr/bin/env python3
"""Run the E54 overlay in a disposable Linux reader checkout."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('reader', type=Path)
    p.add_argument('corpus', type=Path)
    p.add_argument('out', type=Path)
    p.add_argument('--shards', type=int, default=4)
    a = p.parse_args()
    reader, corpus, out = a.reader.resolve(), a.corpus.resolve(), a.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    report = out / 'report.json'
    # Invalidate prior success before environment, package or build checks.
    report.write_text(json.dumps({
        'pass': False, 'classes': {'execution_or_prerequisite': 1}}, indent=2) + '\n')
    # Reusing scratch is supported, but no shard/log/combined rows are reused.
    out = Path(tempfile.mkdtemp(prefix='invocation-', dir=out))
    if not 1 <= a.shards <= 16:
        p.error('shards must be in 1..16')
    env = os.environ.copy()
    if env.get('CARGO_TARGET_DIR'):
        p.error('use the reader checkout default target')
    # Keep rustup/cargo installations available while tests get a private home.
    env.setdefault('CARGO_HOME', str(Path.home() / '.cargo'))
    env.setdefault('RUSTUP_HOME', str(Path.home() / '.rustup'))
    for key, directory in [('HOME', 'home'), ('TMPDIR', 'tmp'),
                           ('XDG_CONFIG_HOME', 'config'), ('XDG_CACHE_HOME', 'cache'),
                           ('XDG_DATA_HOME', 'data'), ('XDG_RUNTIME_DIR', 'runtime')]:
        path = out / directory
        path.mkdir(mode=0o700, exist_ok=True)
        env[key] = str(path)
    env['ORCHESTRY_GLOBAL_CONFIG_PATH'] = str(out / 'config' / 'global.yml')
    for key in list(env):
        if key.startswith('E52_'):
            del env[key]

    def call(command, log, extra=None):
        with (out / log).open('w') as stream:
            subprocess.run(command, cwd=reader, env=env | (extra or {}),
                           stdout=stream, stderr=subprocess.STDOUT, check=True)

    call([sys.executable, '-I', str(HERE / 'verify.py'), str(corpus),
          '--report', str(out / 'package.json')], 'package.log')
    targets = [(HERE / 'reader_replay.rs', reader / 'crates/orch-infra/tests/e52_replay.rs'),
               (HERE / 'importer_replay.rs', reader / 'crates/orch-infra/src/import/e52_replay.rs')]
    if any(target.exists() for _, target in targets):
        raise ValueError('replay overlay already exists')
    for source, target in targets:
        shutil.copyfile(source, target)
    module = reader / 'crates/orch-infra/src/import/mod.rs'
    text = module.read_text()
    module.write_text(text + '\n#[cfg(test)]\nmod e52_replay;\n')

    def build(args, name, log):
        proc = subprocess.run(['cargo', 'test', '--locked', '-p', 'orch-infra', *args,
                               '--no-run', '--message-format=json'], cwd=reader, env=env,
                              text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        (out / log).write_text(proc.stderr)
        proc.check_returncode()
        binaries = [j['executable'] for line in proc.stdout.splitlines()
                    if (j := json.loads(line)).get('reason') == 'compiler-artifact'
                    and j.get('executable') and j['target']['name'] == name]
        if len(binaries) != 1:
            raise ValueError('expected exactly one replay binary')
        return binaries[0]

    try:
        ext = build(['--test', 'e52_replay'], 'e52_replay', 'build-public.log')
        lib = build(['--lib'], 'orch_infra', 'build-importer.log')
        jobs = []
        with ThreadPoolExecutor(max_workers=a.shards + 1) as pool:
            for i in range(a.shards):
                jobs.append(pool.submit(call, [ext, '--exact', 'e52_replay_plan'],
                            f'public-{i}.log', {'E52_PLAN': str(corpus / 'plan.tsv'),
                            'E52_OUT': str(out / f'public-{i}.tsv'),
                            'E52_BLOBS': str(corpus / 'blobs'), 'E52_SHARD': f'{i}/{a.shards}'}))
            jobs.append(pool.submit(call, [lib, '--exact', 'import::e52_replay::e52_replay_importer_plan'],
                        'importer.log', {'E52_PLAN_IMPORTER': str(corpus / 'plan-importer.tsv'),
                        'E52_OUT_IMPORTER': str(out / 'importer.tsv'), 'E52_BLOBS': str(corpus / 'blobs')}))
            # Unlike shell `wait`, inspect every child status. Coverage below also
            # rejects a silently truncated shard or a test filter matching zero tests.
            errors = []
            for job in jobs:
                try:
                    job.result()
                except Exception as error:
                    errors.append(type(error).__name__)
        if errors:
            raise RuntimeError('replay child failed: ' + ','.join(errors))
        with (out / 'results.tsv').open('w') as combined:
            for path in [*(out / f'public-{i}.tsv' for i in range(a.shards)), out / 'importer.tsv']:
                combined.write(path.read_text())
        call([sys.executable, '-I', str(HERE / 'verify.py'), str(corpus), '--results',
              str(out / 'results.tsv'), '--report', str(report)], 'verify.log')
    finally:
        for _, target in targets:
            target.unlink(missing_ok=True)
        module.write_text(text)
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as error:
        # No parser text or source bytes in workflow command annotations.
        print(f'E54 execution failed ({type(error).__name__}); inspect isolated runner logs', file=sys.stderr)
        sys.exit(1)
