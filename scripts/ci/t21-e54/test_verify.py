#!/usr/bin/env python3
"""Negative controls for the exact keyed replay matcher."""
import importlib.util
from pathlib import Path
import tempfile
import unittest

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


if __name__ == '__main__':
    unittest.main()
