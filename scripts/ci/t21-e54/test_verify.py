#!/usr/bin/env python3
"""Negative controls for the exact keyed replay matcher."""
import hashlib
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('e54_verify', Path(__file__).with_name('verify.py'))
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)


class ReplayVerifier(unittest.TestCase):
    def setUp(self):
        self.key = 'D:0123456789ab:shared'
        self.row = ['accept', '-', '-', '-', 'abc', '']
        self.expected = {self.key: self.row}

    def check_class(self, actual, kind):
        report = verify.compare(self.expected, actual)
        self.assertFalse(report['pass'])
        self.assertEqual(report['classes'], {kind: 1})

    def test_exact_rows_pass(self):
        self.assertTrue(verify.compare(self.expected, self.expected)['pass'])

    def test_empty_results_fail_as_missing(self):
        self.check_class({}, 'missing')

    def test_extra_result_fails(self):
        self.check_class(self.expected | {'other': self.row}, 'unexpected')

    def test_changed_admission_fails(self):
        self.check_class({self.key: ['refuse', '-', '-', '-', '-', '']}, 'admission')

    def test_changed_value_fails(self):
        self.check_class({self.key: self.row[:4] + ['wrong', '']}, 'value')

    def test_changed_diagnostic_fails(self):
        self.check_class({self.key: self.row[:5] + ['different']}, 'diagnostic')

    def test_panic_fails(self):
        self.check_class({self.key: ['panic', '-', '-', '-', '-', '']}, 'panic')

    def test_duplicate_key_fails_before_dict_can_hide_it(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory) / 'results.tsv'
            row = '\t'.join([self.key] + self.row) + '\n'
            p.write_text(row + row)
            with self.assertRaisesRegex(ValueError, 'duplicate'):
                verify.read_rows(p, 7)

    def test_truncated_row_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory) / 'results.tsv'
            p.write_text(self.key + '\taccept\n')
            with self.assertRaisesRegex(ValueError, 'malformed'):
                verify.read_rows(p, 7)


class PackageVerifier(unittest.TestCase):
    def make_package(self, root, data=b'key: synthetic\n'):
        digest = hashlib.sha256(data).hexdigest()
        (root / 'blobs').mkdir()
        (root / 'blobs' / digest).write_bytes(data)
        public, importer, expected = [], [], []
        for entry in sorted(verify.ENTRIES):
            key = f'D:{digest[:12]}:{entry}'
            row = f'{key}\t{digest}\t{entry}\tdefault\t\n'
            (importer if entry in {'importer_check', 'importer_decode'} else public).append(row)
            expected.append(f'{key}\tfrozen\taccept\t-\t-\t-\tvalue\t\n')
        for name, rows in [('plan.tsv', public), ('plan-importer.tsv', importer),
                           ('expected-rows.tsv', expected)]:
            (root / name).write_text(''.join(rows))
        return {'documents': 1, 'rows': 7, 'public_rows': 5, 'importer_rows': 2,
                'defaults_per_entry': 1, 'controls': {}, 'files': {
                    name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                    for name in ['plan.tsv', 'plan-importer.tsv', 'expected-rows.tsv']}}

    def test_complete_package_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(verify, 'CONTRACT', self.make_package(root)):
                self.assertEqual(len(verify.package(root)), 7)

    def test_corrupt_blob_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            contract = self.make_package(root)
            next((root / 'blobs').iterdir()).write_bytes(b'changed')
            with patch.object(verify, 'CONTRACT', contract):
                with self.assertRaisesRegex(ValueError, 'blob content mismatch'):
                    verify.package(root)

    def test_changed_expectation_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            contract = self.make_package(root)
            with (root / 'expected-rows.tsv').open('a') as stream:
                stream.write('unapproved expectation\n')
            with patch.object(verify, 'CONTRACT', contract):
                with self.assertRaisesRegex(ValueError, 'frozen contract digest mismatch'):
                    verify.package(root)

    def test_private_path_cannot_be_packaged(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            contract = self.make_package(root, b'path: /home/captured/source\n')
            with patch.object(verify, 'CONTRACT', contract):
                with self.assertRaisesRegex(ValueError, 'private absolute path'):
                    verify.package(root)


if __name__ == '__main__':
    unittest.main()
