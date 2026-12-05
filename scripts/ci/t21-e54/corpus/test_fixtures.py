#!/usr/bin/env python3
"""Tests of the public fixture copies under fixtures/ and their INDEX.tsv.

python3 -I scripts/ci/t21-e54/corpus/test_fixtures.py

Every file in fixtures/ is a verbatim copy of a tracked public YAML file of this repository. INDEX.tsv has one row
per copy: the flattened name (the path with `/` written `__`), the SHA-256 of the bytes, and `<path>@<ref>` where the
bytes are public: `main`, or, for the three `f2_decoder` task files, the head commit of the open PR 631 until it
merges. No recipe may read a fixture that INDEX.tsv does not name, so the first group of tests pins the index and the
file set; the second group needs no clone. Only the last class reads a clone of the public repository, and only when
E54_SOURCE_REPO names one: then every copy must equal the bytes at its cited path and ref, whatever INDEX.tsv says.
"""
import hashlib
import os
from pathlib import Path
import re
import subprocess
import unittest

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / 'fixtures'

# The digest of INDEX.tsv itself. Each row carries the digest of one copy, so editing a copy and its row together would
# pass every other test here: pinning the index closes that, and a change of this value is a change of the corpus.
INDEX_SHA256 = '071fd3723df9ac3c983d0773738c9ff0d242891a90cf4eb99fad1200775a9774'
ROWS = 95
PR631_HEAD = '1b26998b334e254d67fb5541ede5bc3a99cecd52'
DECODER_DIR = 'crates/orch-infra/tests/fixtures/f2_decoder/'
DECODER_FILES = ['tsk_plain.yml', 'tsk_rich.yml', 'tsk_tricky.yml']


def index_rows():
    """[(name, sha256, path, ref)] in file order."""
    rows = []
    for line in (FIXTURES / 'INDEX.tsv').read_bytes().decode('utf-8').split('\n')[:-1]:
        name, digest, source = line.split('\t')
        path, ref = source.rsplit('@', 1)
        rows.append((name, digest, path, ref))
    return rows


class Index(unittest.TestCase):
    def test_index_digest_equals_the_pinned_value(self):
        self.assertEqual(hashlib.sha256((FIXTURES / 'INDEX.tsv').read_bytes()).hexdigest(), INDEX_SHA256)

    def test_index_has_exactly_the_pinned_number_of_three_field_rows_ending_in_one_line_feed(self):
        raw = (FIXTURES / 'INDEX.tsv').read_bytes()
        self.assertEqual((raw.endswith(b'\n'), b'\r' in raw, [len(l.split(b'\t')) for l in raw.split(b'\n')[:-1]]),
                         (True, False, [3] * ROWS))

    def test_index_rows_are_sorted_by_name_and_names_are_unique(self):
        names = [r[0] for r in index_rows()]
        self.assertEqual(names, sorted(set(names)))

    def test_every_name_is_its_source_path_with_slashes_written_double_underscore(self):
        self.assertEqual([(n, p.replace('/', '__')) for n, _d, p, _r in index_rows() if n != p.replace('/', '__')], [])

    def test_every_digest_is_lower_case_hex_of_64_characters(self):
        self.assertEqual([d for _n, d, _p, _r in index_rows() if not re.fullmatch(r'[0-9a-f]{64}', d)], [])


class Files(unittest.TestCase):
    def test_fixture_directory_holds_exactly_the_index_and_the_files_it_names(self):
        on_disk = sorted(p.name for p in FIXTURES.iterdir())
        self.assertEqual(on_disk, sorted(['INDEX.tsv'] + [r[0] for r in index_rows()]))

    def test_every_copy_hashes_to_the_digest_of_its_row(self):
        wrong = [n for n, d, _p, _r in index_rows() if hashlib.sha256((FIXTURES / n).read_bytes()).hexdigest() != d]
        self.assertEqual(wrong, [])

    def test_no_entry_is_a_directory_or_a_symbolic_link(self):
        self.assertEqual([p.name for p in FIXTURES.iterdir() if p.is_symlink() or not p.is_file()], [])

    def test_every_copy_is_a_yaml_file_that_is_not_empty(self):
        self.assertEqual([n for n, _d, _p, _r in index_rows()
                          if not n.endswith(('.yml', '.yaml')) or (FIXTURES / n).stat().st_size == 0], [])

    def test_no_two_copies_share_a_source_path(self):
        paths = [p for _n, _d, p, _r in index_rows()]
        self.assertEqual(len(paths), len(set(paths)))


class Provenance(unittest.TestCase):
    def test_exactly_the_three_f2_decoder_task_files_cite_the_pr_631_head_and_the_rest_cite_main(self):
        refs = {p: r for _n, _d, p, r in index_rows()}
        decoder = {DECODER_DIR + f: PR631_HEAD for f in DECODER_FILES}
        self.assertEqual({p: r for p, r in refs.items() if r != 'main'}, decoder)

    def test_every_path_is_a_relative_path_inside_the_repository(self):
        bad = [p for _n, _d, p, _r in index_rows()
               if p.startswith('/') or '..' in p.split('/') or '\\' in p or p.startswith('scripts/ci/t21-e54/')]
        self.assertEqual(bad, [])

    def test_no_copy_cites_a_private_location_or_a_capture(self):
        private = re.compile(r'/(?:home|data|Users|private|tmp|mnt|srv)/|22a617686|capture commit', re.IGNORECASE)
        raw = (FIXTURES / 'INDEX.tsv').read_bytes().decode('utf-8')
        self.assertEqual(private.findall(raw), [])


@unittest.skipUnless(os.environ.get('E54_SOURCE_REPO'),
                     'E54_SOURCE_REPO names no clone of the public repository: the copies are not compared with it')
class PublicBytes(unittest.TestCase):
    """Each copy against the bytes at its cited path and ref in a clone of the public repository."""

    @classmethod
    def setUpClass(cls):
        cls.repo = os.environ['E54_SOURCE_REPO']
        cls.main = next((r for r in ('origin/main', 'main') if cls.git('rev-parse', '--verify', '-q', r + '^{commit}')[0] == 0),
                        None)

    @classmethod
    def git(cls, *args):
        done = subprocess.run(['git', '-C', cls.repo, *args], capture_output=True, check=False)
        return done.returncode, done.stdout

    def test_the_clone_has_a_main_branch(self):
        self.assertIsNotNone(self.main)

    def test_every_copy_equals_the_bytes_at_its_cited_path_and_ref(self):
        for name, _digest, path, ref in index_rows():
            with self.subTest(name=name):
                code, public = self.git('cat-file', 'blob', '%s:%s' % (self.main if ref == 'main' else ref, path))
                self.assertEqual((code, public), (0, (FIXTURES / name).read_bytes()))

    def test_the_pr_631_head_is_in_the_clone(self):
        self.assertEqual(self.git('cat-file', '-t', PR631_HEAD), (0, b'commit\n'))


if __name__ == '__main__':
    unittest.main()
