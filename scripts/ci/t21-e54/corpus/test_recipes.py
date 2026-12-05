#!/usr/bin/env python3
"""Tests of the synthetic E54 corpus recipes: determinism, pinned identities, structure and privacy.

python3 -I scripts/ci/t21-e54/corpus/test_recipes.py

No Rust, network, clock or private input is used; every document comes from the recipe modules.
"""
import hashlib
import importlib
from pathlib import Path
import re
import sys
import unittest

HERE = Path(__file__).resolve().parent
RECIPES = HERE / 'recipes'
sys.path.insert(0, str(RECIPES))

LS = '\u2028'
PS = '\u2029'
# A machine path, a user directory or a CI scratch directory has no place in a public document or source.
PRIVATE = re.compile(rb'/(?:home|data|Users|private|tmp|mnt|srv|var)/')

_RUNS = {}


def pinned():
    """family -> (outputs, documents, identity) from family_identities.tsv."""
    rows = {}
    for line in (HERE / 'family_identities.tsv').read_text(encoding='utf-8').split('\n')[:-1]:
        family, outputs, documents, identity = line.split('\t')
        rows[family] = (int(outputs), int(documents), identity)
    return rows


def run(family):
    """(list of (label, bytes)) of one family, generated once per test process."""
    if family not in _RUNS:
        _RUNS[family] = list(importlib.import_module(family).generate())
    return _RUNS[family]


def summary(documents):
    ids = sorted({hashlib.sha256(data).hexdigest() for _label, data in documents})
    identity = hashlib.sha256(''.join(i + '\n' for i in ids).encode('ascii')).hexdigest()
    return len(documents), len(ids), identity


class Pins(unittest.TestCase):
    def test_every_family_file_has_a_pinned_row_and_every_row_a_file(self):
        files = {p.stem for p in RECIPES.glob('*.py') if not p.name.startswith('_')}
        self.assertEqual(files, set(pinned()))

    def test_each_family_reproduces_its_pinned_outputs_documents_and_identity(self):
        for family, row in pinned().items():
            with self.subTest(family=family):
                self.assertEqual(summary(run(family)), row)

    def test_a_second_generation_is_byte_identical_to_the_first(self):
        for family in pinned():
            with self.subTest(family=family):
                again = list(importlib.import_module(family).generate())
                self.assertEqual(again, run(family))

    def test_every_label_is_unique_within_its_family(self):
        for family in pinned():
            with self.subTest(family=family):
                labels = [label for label, _data in run(family)]
                self.assertEqual(len(labels), len(set(labels)))

    def test_every_document_is_bytes(self):
        for family in pinned():
            with self.subTest(family=family):
                self.assertTrue(all(isinstance(data, bytes) for _label, data in run(family)))


class Privacy(unittest.TestCase):
    def test_no_document_holds_a_machine_path(self):
        for family in pinned():
            with self.subTest(family=family):
                bad = [label for label, data in run(family) if PRIVATE.search(data)]
                self.assertEqual(bad, [])

    def test_no_recipe_source_or_pinned_row_holds_a_machine_path(self):
        files = [*RECIPES.glob('*.py'), HERE / 'family_identities.tsv', HERE / 'README.md']
        for path in files:
            with self.subTest(path=path.name):
                self.assertIsNone(PRIVATE.search(path.read_bytes()))


class CoreLib(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.core = importlib.import_module('core_lib')
        cls.docs = dict(run('core_lib'))

    def stem(self, name):
        return sorted(label for label in self.docs if label.split('#')[0] == name)

    def test_the_rng_is_xorshift64_with_marsaglias_13_7_17_shifts(self):
        # The widely published first outputs of this generator for the seed 88172645463325252.
        rng = self.core.Rng(88172645463325252)
        self.assertEqual([rng.next() for _ in range(3)],
                         [8748534153485358512, 3040900993826735515, 3453997556048239312])

    def test_the_generated_corpus_keeps_only_documents_that_hold_an_ls_or_a_ps(self):
        corpus = self.core.generated_corpus()
        self.assertEqual((len(corpus), all(LS in d or PS in d for d in corpus)), (14142, True))

    def test_every_generated_document_has_a_control_that_is_the_text_with_x_for_each_ls_and_ps(self):
        corpus = self.core.generated_corpus()
        controls = [self.docs['generated_documents.control#%d' % i] for i in range(len(corpus))]
        expected = [d.replace(LS, 'x').replace(PS, 'x').encode('utf-8') for d in corpus]
        self.assertEqual(controls, expected)

    def test_every_template_family_yields_one_document_per_break_and_template(self):
        # 16, 8, 12 and 26 templates, each with an LS and a PS (the module header names the same numbers).
        counts = {name: len(self.stem(name)) for name in (
            'a_raw_ls_or_ps_in_a_quoted_value', 'a_raw_ls_or_ps_in_a_block_value',
            'a_block_header_is_not_a_pipe_or_an_angle_bracket',
            'a_raw_ls_or_ps_that_cannot_be_proven_is_refused_by_name')}
        self.assertEqual(counts, {
            'a_raw_ls_or_ps_in_a_quoted_value': 16 * 2,
            'a_raw_ls_or_ps_in_a_block_value': 8 * 2,
            'a_block_header_is_not_a_pipe_or_an_angle_bracket': 12 * 2,
            'a_raw_ls_or_ps_that_cannot_be_proven_is_refused_by_name': 26 * 2})

    def test_the_budget_documents_sit_exactly_at_and_one_byte_over_the_shared_allowance(self):
        sizes = sorted({len(data) for data in self.docs.values()})
        ceiling = self.core.SHARED_SOURCE_BYTES
        self.assertEqual((len(self.docs['the_allowance_at_the_readers_ceiling#0']), sizes[-1]),
                         (ceiling, ceiling + 1))

    def test_the_nel_documents_have_an_lf_twin_that_is_the_same_text_with_the_nel_rewritten(self):
        pairs = [(self.docs['a_raw_nel_reads_as_its_lf_twin#%d' % i],
                  self.docs['a_raw_nel_reads_as_its_lf_twin.twin#%d' % i]) for i in range(43)]
        self.assertTrue(all(self.core.lf_twin(a.decode('utf-8')).encode('utf-8') == b for a, b in pairs))


if __name__ == '__main__':
    unittest.main()
