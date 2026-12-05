#!/usr/bin/env python3
"""Benign runner controls: synthetic rows, fake compiler, real replay children."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


runner = load('e54_run', 'run.py')
controls = load('e54_controls', 'test_verify.py')
verify = controls.verify
REAL_RUN = subprocess.run


class RunnerFreshness(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.reader = self.root / 'reader'
        self.module = self.reader / 'crates/orch-infra/src/import/mod.rs'
        self.module.parent.mkdir(parents=True)
        (self.reader / 'crates/orch-infra/tests').mkdir()
        self.module.write_text('// original module\n')
        self.corpus = self.root / 'corpus'
        self.corpus.mkdir()
        self.contract = controls.PackageVerifier().make_package(self.corpus)
        with patch.object(verify, 'CONTRACT', self.contract):
            self.expected = verify.package(self.corpus)
        self.out = self.root / 'out'
        self.out.mkdir()
        self.child = self.root / 'child'
        self.child.write_text(f'#!{sys.executable}\n' + '''import json, os
from pathlib import Path
key = 'E52_OUT' if 'E52_OUT' in os.environ else 'E52_OUT_IMPORTER'
if os.environ['CONTROL_MODE'] == 'none' or (os.environ['CONTROL_MODE'] == 'public' and key != 'E52_OUT'):
    raise SystemExit(0)
rows = json.loads(os.environ['CONTROL_ROWS'])
plan = Path(os.environ['E52_PLAN' if key == 'E52_OUT' else 'E52_PLAN_IMPORTER'])
keys = [line.split('\\t')[0] for line in plan.read_text().splitlines()]
Path(os.environ[key]).write_text(''.join('\\t'.join([k] + rows[k]) + '\\n' for k in keys))
''')
        self.child.chmod(0o700)
        self.children = 0

    def seed(self):
        for plan, name in [('plan.tsv', 'public-0.tsv'), ('plan-importer.tsv', 'importer.tsv')]:
            keys = [line.split('\t')[0] for line in (self.corpus / plan).read_text().splitlines()]
            (self.out / name).write_text(''.join('\t'.join([k] + self.expected[k]) + '\n' for k in keys))
        (self.out / 'results.tsv').write_text('prior combined rows')
        (self.out / 'report.json').write_text('{"pass": true, "prior": true}')

    def execute(self, mode='all', target=''):
        def dispatch(command, **kwargs):
            if command[0] == 'cargo':
                name = 'orch_infra' if '--lib' in command else 'e52_replay'
                artifact = {'reason': 'compiler-artifact', 'executable': str(self.child),
                            'target': {'name': name}}
                return subprocess.CompletedProcess(command, 0, json.dumps(artifact), '')
            if len(command) > 2 and command[2] == str(runner.HERE / 'verify.py'):
                with patch.object(sys, 'argv', [command[2], *command[3:]]), patch.object(verify, 'CONTRACT', self.contract):
                    status = verify.main()
                result = subprocess.CompletedProcess(command, status)
                result.check_returncode()
                return result
            self.children += 1
            return REAL_RUN(command, **kwargs)

        with patch.dict(os.environ, {'CONTROL_MODE': mode, 'CONTROL_ROWS': json.dumps(self.expected),
                                    'CARGO_TARGET_DIR': target}), patch.object(sys, 'argv',
                ['run.py', str(self.reader), str(self.corpus), str(self.out), '--shards', '1']), \
                patch.object(runner.subprocess, 'run', side_effect=dispatch):
            return runner.main()

    def assert_failed_summary(self):
        report = json.loads((self.out / 'report.json').read_text())
        self.assertFalse(report['pass'])
        self.assertNotIn('prior', report)

    def test_reused_scratch_cannot_pass_with_zero_output_children(self):
        self.seed()
        with self.assertRaises((OSError, RuntimeError, subprocess.CalledProcessError)):
            self.execute('none')
        self.assertEqual(self.children, 2)
        self.assert_failed_summary()

    def test_missing_new_importer_rows_cannot_use_prior_shard(self):
        self.seed()
        with self.assertRaises((OSError, RuntimeError, subprocess.CalledProcessError)):
            self.execute('public')
        self.assert_failed_summary()

    def test_package_failure_replaces_prior_summary_before_children(self):
        self.seed()
        (self.corpus / 'plan.tsv').write_text('corrupt')
        with self.assertRaises(subprocess.CalledProcessError):
            self.execute()
        self.assertEqual(self.children, 0)
        self.assert_failed_summary()

    def test_environment_failure_replaces_prior_summary_before_children(self):
        self.seed()
        with self.assertRaises(SystemExit):
            self.execute(target='forbidden-target')
        self.assertEqual(self.children, 0)
        self.assert_failed_summary()

    def test_fresh_success_and_reused_success_have_distinct_shards(self):
        self.assertEqual(self.execute(), 0)
        first = set(self.out.rglob('public-0.tsv'))
        self.assertTrue(json.loads((self.out / 'report.json').read_text())['pass'])
        self.assertEqual(self.execute(), 0)
        self.assertEqual(len(set(self.out.rglob('public-0.tsv')) - first), 1)
        self.assertTrue(json.loads((self.out / 'report.json').read_text())['pass'])
        self.assertEqual(self.module.read_text(), '// original module\n')
        self.assertFalse((self.module.parent / 'e52_replay.rs').exists())
        self.assertFalse((self.reader / 'crates/orch-infra/tests/e52_replay.rs').exists())


if __name__ == '__main__':
    unittest.main()
