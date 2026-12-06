#!/usr/bin/env python3
"""Tests of the synthetic E54 corpus recipes: determinism, pinned identities, structure and privacy.

python3 -I scripts/ci/t21-e54/corpus/test_recipes.py

No Rust, network, clock or private input is used; every document comes from the recipe modules. One test class
(RustSources) also checks the pinned Rust blobs against a clone of the public repository, and only when
E54_SOURCE_REPO names one; without it that class is skipped, loudly.
"""
import ast
import datetime
import hashlib
import importlib
import json
import lzma
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
RECIPES = HERE / 'recipes'
NOTICES = HERE.parents[3] / 'THIRD-PARTY-NOTICES.md'
sys.path.insert(0, str(RECIPES))

NEL = '\u0085'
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
        files = [*RECIPES.glob('*.py'), RECIPES / 'rust_source_pins.tsv', RECIPES / 'tail_docs.tsv', HERE / 'family_identities.tsv',
                 HERE / 'controls.tsv', HERE / 'README.md']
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


def group(documents, pattern=r'[#.].*'):
    """label stem -> count, the part of each label before its first '#' or '.'."""
    counts = {}
    for label, _data in documents:
        stem = re.sub(pattern, '', label)
        counts[stem] = counts.get(stem, 0) + 1
    return counts


# The break each label names, written out here so a module that mislabels its breaks cannot agree with itself.
LF = '\n'
LABELLED = (('NEL', NEL), ('LS', LS), ('PS', PS), ('LF', LF))


def substituted(template, brk):
    return template.replace('{B}', brk).encode('utf-8')


class SharedDocuments(unittest.TestCase):
    def ids(self, family):
        return {hashlib.sha256(data).hexdigest() for _label, data in run(family)}

    def test_the_documents_e47_shares_with_core_lib_leave_the_7747_the_capture_assigned_to_e47(self):
        # The capture assigns each document to the first family that yields it. 7,747 is that count for e47;
        # the other 177 of its 7,924 distinct documents are core_lib's.
        self.assertEqual((len(self.ids('e47') & self.ids('core_lib')), len(self.ids('e47') - self.ids('core_lib'))),
                         (177, 7747))

    def test_the_documents_e48_shares_with_core_lib_and_e47_leave_2174_of_which_infra_lib_yields_32_first(self):
        # The capture assigns 2,142 to e48: infra_lib is published in a later slice than e48 but precedes it in the complete
        # generator's family order (core_lib, e47, infra_lib, e48, f2, tail), so it yields 32 of the 2,174 first.
        shared = self.ids('core_lib') | self.ids('e47')
        self.assertEqual((len(self.ids('e48') & shared), len(self.ids('e48') - shared)), (502, 2174))

    def test_the_documents_infra_lib_shares_with_core_lib_and_e47_leave_the_45225_the_capture_assigned_to_it(self):
        # 195 of its 45,729 distinct documents are core_lib's and 309 more are e47's; the other 45,225 are infra_lib's,
        # and 32 of those are also documents e48 yields.
        earlier = self.ids('core_lib') | self.ids('e47')
        infra = self.ids('infra_lib')
        self.assertEqual((len(infra & self.ids('core_lib')), len((infra & self.ids('e47')) - self.ids('core_lib')),
                          len(infra - earlier), len((self.ids('e48') - earlier) & infra)), (195, 309, 45225, 32))


class F2SharedDocuments(unittest.TestCase):
    def test_the_documents_f2_shares_with_the_earlier_families_leave_the_487_the_capture_assigned_to_it_and_two_no_reader_receives(self):
        # generate.py orders the families core_lib, e47, infra_lib, e48, f2, tail. Of f2's 530 distinct documents 41 are
        # earlier families' (25 core_lib, 14 infra_lib, 2 e48); of the other 489 the capture assigns 487 to f2, and the two
        # 1 MiB + 1 byte budget cases are named by no plan row: generate.py counts and drops them.
        ids = {family: {hashlib.sha256(data).hexdigest() for _label, data in run(family)} for family in ('core_lib', 'e47', 'infra_lib', 'e48', 'f2')}
        earlier = ids['core_lib'] | ids['e47'] | ids['infra_lib'] | ids['e48']
        mine = [(label, len(data)) for label, data in run('f2') if hashlib.sha256(data).hexdigest() not in earlier]
        dropped = sorted(label for label, size in mine if size == 1_048_577 and
                         label in ('import_preflight_compat.budgets_and_file_kind#config comment', 'source_budget.each_yaml_budget#1048577 bytes'))
        self.assertEqual((len(ids['f2'] & earlier), len(ids['f2'] - earlier), dropped),
                         (41, 489, ['import_preflight_compat.budgets_and_file_kind#config comment', 'source_budget.each_yaml_budget#1048577 bytes']))


class E47(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.e47 = importlib.import_module('e47')
        cls.docs = dict(run('e47'))

    def test_a_nel_and_a_lone_cr_become_a_line_feed_and_a_crlf_and_an_ls_or_ps_stay(self):
        self.assertEqual(self.e47.canonical_line_breaks('a\u0085b\rc\r\nd\re' + LS + PS + '\r'),
                         'a\nb\nc\r\nd\ne' + LS + PS + '\n')

    def test_a_text_without_a_nel_is_returned_unchanged_even_when_it_holds_a_lone_cr(self):
        self.assertEqual(self.e47.canonical_line_breaks('a\rb'), 'a\rb')

    def test_the_rng_is_xorshift64_with_marsaglias_13_7_17_shifts(self):
        rng = self.e47._Rng(88172645463325252)
        self.assertEqual([rng.next() for _ in range(3)],
                         [8748534153485358512, 3040900993826735515, 3453997556048239312])

    def test_the_matrix_is_114_templates_each_read_with_a_nel_an_ls_and_a_ps(self):
        self.assertEqual(group(run('e47'), r'#.*'), {
            'nel_matrix': 2 * 114, 'ls_ps_matrix': 2 * 114, 'escaped_break': 3,
            'generated_nel_documents': 7410, 'writer_shapes': 33,
            'import_shapes.ls_or_ps_refused': 14, 'import_shapes.refusal_echoes_nothing': 4,
            'import_shapes.nel_read_as_lf': 14, 'import_shapes.escape_is_data': 3,
            'import_shapes.reader_disagreements': 13, 'import_shapes.byte_ceiling': 1})

    def test_each_matrix_document_is_its_template_with_the_break_put_where_the_marker_stands(self):
        wrong = []
        for name, template in self.e47._matrix():
            for label, brk in LABELLED[:3]:
                key = 'nel_matrix#%s.NEL' % name if label == 'NEL' else 'ls_ps_matrix#%s.%s' % (name, label)
                if self.docs[key] != substituted(template, brk):
                    wrong.append(key)
        self.assertEqual(wrong, [])

    def test_each_nel_matrix_document_has_a_twin_that_is_the_same_text_with_each_nel_and_lone_cr_a_line_feed(self):
        # Derived here without `canonical_line_breaks`: a CR not followed by LF, and every NEL, become LF.
        wrong = [label for label, data in self.docs.items()
                 if label.startswith('nel_matrix#') and not label.endswith('.twin')
                 and self.docs[label + '.twin'] != re.sub(rb'\r(?!\n)', b'\n', data).replace(NEL.encode(), b'\n')]
        self.assertEqual(wrong, [])

    def test_a_matrix_template_with_a_cr_beside_the_break_keeps_that_cr_in_its_twin(self):
        # `canonical_line_breaks` turns a lone CR into a line feed; a CR before a CRLF's LF stays.
        self.assertEqual(self.docs['nel_matrix#neighbour.crlf_after.NEL.twin'], b"k: 'a\n\r\nb'\n")

    def test_the_escaped_break_documents_hold_the_two_ascii_characters_and_no_break(self):
        for escape in ('\\N', '\\L', '\\P'):
            with self.subTest(escape=escape):
                data = self.docs['escaped_break#' + escape]
                self.assertEqual((data, any(c in data.decode() for c in (NEL, LS, PS))),
                                 (('k: "a%sb"\n' % escape).encode(), False))

    def test_every_generated_nel_document_holds_a_nel_and_its_twin_holds_none(self):
        pairs = [(self.docs[l], self.docs[l + '.twin']) for l in self.docs
                 if l.startswith('generated_nel_documents#') and not l.endswith('.twin')]
        self.assertEqual((len(pairs), all(NEL.encode() in a and NEL.encode() not in b for a, b in pairs)),
                         (3705, True))

    def test_the_byte_ceiling_document_is_exactly_one_mebibyte_of_a_task_file_and_a_comment_of_nels(self):
        data = self.docs['import_shapes.byte_ceiling#at']
        self.assertEqual((len(data), data.startswith(self.e47.task_yaml('t').encode() + b'#'),
                          data.count(NEL.encode()) > 500_000),
                         (1_048_576, True, True))

    def test_each_ls_and_ps_import_shape_holds_its_break_and_a_task_file_text(self):
        for label, brk in (('LS', LS), ('PS', PS)):
            with self.subTest(label=label):
                texts = [self.docs['import_shapes.ls_or_ps_refused#%s.%d' % (label, i)].decode() for i in range(7)]
                self.assertEqual([brk in t for t in texts], [True] * 7)

    def test_the_refusal_documents_carry_a_private_marker_that_a_refusal_must_not_echo(self):
        marked = [self.docs['import_shapes.refusal_echoes_nothing#%d' % i] for i in range(4)]
        self.assertEqual([b'private-marker' in d for d in marked], [True] * 4)

    def test_each_nel_import_shape_has_a_lf_twin_that_is_the_same_task_file_with_a_line_feed(self):
        for i in range(6):
            with self.subTest(i=i):
                nel = self.docs['import_shapes.nel_read_as_lf#%d' % i]
                lf = self.docs['import_shapes.nel_read_as_lf#%d.lf' % i]
                self.assertEqual(nel.replace(NEL.encode(), b'\n'), lf)

    def test_the_writer_shapes_are_the_files_the_repository_writer_leaves_for_each_break(self):
        for label, brk in (('NEL', NEL), ('LS', LS), ('PS', PS)):
            with self.subTest(label=label):
                text = 'alpha%sbeta' % brk
                self.assertEqual(self.docs['writer_shapes#%s.0' % label],
                                 importlib.import_module('_e48_writer').write_yaml_task(title=text, description=text))


class E48(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.e48 = importlib.import_module('e48')
        cls.docs = dict(run('e48'))

    def test_the_rng_is_xorshift64_with_marsaglias_13_7_17_shifts(self):
        rng = self.e48.Rng(88172645463325252)
        self.assertEqual([rng.next() for _ in range(3)],
                         [8748534153485358512, 3040900993826735515, 3453997556048239312])

    def test_the_corpus_is_114_matrix_46_extra_and_19_writer_templates_each_with_four_breaks(self):
        self.assertEqual((len(self.e48.matrix()), len(self.e48.extras()), len(self.e48.writer_shapes()),
                          len(self.e48.cases())), (114, 46, 19, 179 * 4))

    def test_the_generated_documents_fall_in_the_groups_the_module_header_names_with_these_counts(self):
        self.assertEqual(group(run('e48')), {'corpus': 716, 'header': 1600, 'header_lf': 352, 'soak': 637,
                                             'accounting': 6, 'scratch': 5, 'reported': 6, 'allowance': 1})

    def test_each_template_document_is_the_template_with_the_break_put_where_the_marker_stands(self):
        wrong = []
        for name, template in self.e48.matrix() + self.e48.extras():
            for label, brk in LABELLED:
                if self.docs['corpus#%s.%s' % (name, label)] != substituted(template, brk):
                    wrong.append((name, label))
        self.assertEqual(wrong, [])

    def test_the_lf_variant_of_every_template_holds_none_of_the_three_unicode_breaks(self):
        # A template that holds a NEL, an LS or a PS of its own is the exception; the others are LF-only.
        own = {name for name, template in self.e48.matrix() + self.e48.extras()
               if any(c in template for c in (NEL, LS, PS))}
        bad = [name for name, template in self.e48.matrix() + self.e48.extras()
               if name not in own and any(c in self.docs['corpus#%s.LF' % name].decode() for c in (NEL, LS, PS))]
        self.assertEqual(bad, [])

    def test_a_writer_case_is_the_task_file_the_repository_writer_leaves_for_that_text(self):
        writer = importlib.import_module('_e48_writer')
        shape = self.e48.writer_shapes()[0]
        for label, brk in LABELLED:
            with self.subTest(label=label):
                text = shape.replace('{B}', brk)
                self.assertEqual(self.docs['corpus#writer.%s.%s' % (self.e48.esc(shape), label)],
                                 writer.write_yaml_task(title=text, description=text))

    def test_esc_names_a_control_character_a_latin1_character_and_an_ls_by_its_code_point(self):
        self.assertEqual(self.e48.esc('a\n\r\t\\\x85 éz'), 'a\\n\\r\\t\\\\\\u{85}\\u{2028}\\u{e9}z')

    def test_the_header_documents_come_as_one_ls_and_one_ps_document_per_template(self):
        templates = self.e48.header_documents()
        wrong = [i for i, t in enumerate(templates)
                 if self.docs['header#%d.LS' % i] != t.replace('{B}', LS).encode()
                 or self.docs['header#%d.PS' % i] != t.replace('{B}', PS).encode()]
        self.assertEqual((len(templates), wrong), (800, []))

    def test_the_header_twins_are_the_352_templates_the_ordinary_arm_reads_with_a_plain_line_feed(self):
        # 1,600 LS and PS documents plus these 352 are the 1,952 the capture holds for this test.
        twins = [d for l, d in run('e48') if l.startswith('header_lf#')]
        self.assertEqual((len(twins), any(LS.encode() in d or PS.encode() in d for d in twins)), (352, False))

    def test_a_header_twin_keeps_the_str_tag_and_never_glues_a_comment_to_the_header(self):
        twins = [d.decode() for l, d in run('e48') if l.startswith('header_lf#')]
        self.assertEqual([('!!str ' in t, '|#' in t.split('\n')[0] or '>#' in t.split('\n')[0]) for t in twins
                          if '!!str ' not in t or '|#' in t.split('\n')[0] or '>#' in t.split('\n')[0]], [])

    def test_the_soak_keeps_only_documents_that_hold_a_raw_ls_or_ps(self):
        soak = [d.decode() for l, d in run('e48') if l.startswith('soak#')]
        self.assertEqual((len(soak), all(LS in d or PS in d for d in soak)), (637, True))

    def test_the_soak_draws_eight_rounds_per_template_so_it_has_1280_candidates_before_the_filter(self):
        self.assertEqual(len(self.e48.soak_documents()), (114 + 46) * 8)

    def test_the_soak_changes_when_it_draws_one_round_fewer(self):
        self.assertNotEqual(self.e48.soak_documents(7)[:1], [])
        self.assertEqual(len(self.e48.soak_documents(7)), (114 + 46) * 7)

    def test_the_reported_documents_hold_a_pipe_in_the_key_and_read_a_literal_block_of_two_lines(self):
        keys = sorted(l for l in self.docs if l.startswith('reported#'))
        self.assertEqual((len(keys), all(b': |\n  title' in self.docs[k] and b'|#id' in self.docs[k] for k in keys)),
                         (6, True))

    def test_the_allowance_document_is_the_one_line_a_reader_gets_under_its_own_length(self):
        self.assertEqual(self.docs['allowance#0'], ("k: 'a%sb'\n" % LS).encode())

    def test_the_accounting_documents_hold_the_repeat_counts_their_tests_rely_on(self):
        acc = [self.docs['accounting#%d' % i].decode() for i in range(6)]
        self.assertEqual((acc[1].count('"\\ '), acc[5].count('x, ')), (300, 100))

    def test_the_scratch_documents_repeat_their_scanner_filler_the_counts_the_tests_rely_on(self):
        docs = {l[len('scratch#'):]: d.decode() for l, d in run('e48') if l.startswith('scratch#')}
        self.assertEqual((docs['quoted'].count('a  '), docs['quoted escapes'].count('\\L'),
                          docs['quoted breaks'].count('\n'), docs['block'].count('t\t'),
                          docs['block breaks'].count('\n')), (200, 200, 202, 200, 304))


class Writer(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.writer = importlib.import_module('_e48_writer')

    def test_a_task_file_is_the_eleven_fields_in_struct_order_with_timestamps_quoted(self):
        self.assertEqual(self.writer.write_yaml_task(title='x', description='y'),
                         b"id: tsk_a\ntitle: x\ndescription: y\nstatus: todo\npriority: 2\nlabels: []\n"
                         b"depends_on: []\ncreated_at: '2025-01-01T00:00:00.000Z'\n"
                         b"updated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n")

    def test_a_multi_line_text_is_a_strip_literal_block_under_its_key(self):
        data = self.writer.write_yaml_task(title='a\nb', description='a\nb')
        self.assertEqual(data.split(b'status:')[0], b'id: tsk_a\ntitle: |-\n  a\n  b\ndescription: |-\n  a\n  b\n')

    def test_a_text_the_reader_would_take_for_a_date_is_single_quoted(self):
        self.assertIn(b"title: '2025-01-01'\n", self.writer.write_yaml_task(title='2025-01-01', description='d'))

    def test_a_single_quote_inside_a_plain_text_is_not_doubled(self):
        self.assertIn(b"description: it's\n", self.writer.write_yaml_task(title='t', description="it's"))

    def test_quoting_leaves_a_block_scalars_body_and_a_plain_text_alone(self):
        self.assertEqual(self.writer.quote_ambiguous_scalars('a: 2025-01-01\nb: |\n  2025-01-01\nc: x\n'),
                         "a: '2025-01-01'\nb: |\n  2025-01-01\nc: x\n")

    def test_a_date_and_a_date_time_are_timestamps_and_a_word_is_not(self):
        self.assertEqual([self.writer.is_yaml11_timestamp(v) for v in ('2025-01-01', '2025-01-01T00:00:00.000Z', 'hello')],
                         [True, True, False])

    def test_a_field_the_task_does_not_have_is_refused_by_name(self):
        with self.assertRaisesRegex(KeyError, 'no_such'):
            self.writer.write_yaml_task(no_such=1)

    def test_a_non_empty_label_list_is_refused_because_the_port_emits_an_empty_sequence_only(self):
        with self.assertRaises(ValueError):
            self.writer.write_yaml_task(labels=('x',))


class InfraEmit(unittest.TestCase):
    """`_infra_emit`: `serde_yaml_ng::to_string` over libyaml's emitter, and the repository's writer. Each expected
    string is derived by hand from libyaml's scalar analysis and serde_yaml_ng's style inference, not from the port."""

    @classmethod
    def setUpClass(cls):
        cls.emit = importlib.import_module('_infra_emit')

    def one(self, value):
        return self.emit.to_string({'k': value})

    def test_a_string_that_would_read_back_as_null_a_bool_or_a_number_is_single_quoted(self):
        values = ['', '~', 'null', 'Null', 'true', 'FALSE', '1', '-12', '0x1F', '012', '1.5', '.inf', '-.inf']
        self.assertEqual([self.one(v) for v in values], ["k: '%s'\n" % v for v in values])

    def test_a_word_that_only_looks_like_a_number_is_left_plain(self):
        self.assertEqual([self.one(v) for v in ('inf', 'hello', 'v1', "it's")], ['k: inf\n', 'k: hello\n', 'k: v1\n', "k: it's\n"])

    def test_a_string_with_a_colon_space_a_space_hash_a_leading_or_trailing_space_or_an_indicator_start_is_single_quoted(self):
        values = ['a: b', 'a #b', ' a', 'a ', '- a', '@x', '*x', '%x', 'a:', '"x"']
        self.assertEqual([self.one(v) for v in values],
                         ["k: 'a: b'\n", "k: 'a #b'\n", "k: ' a'\n", "k: 'a '\n", "k: '- a'\n", "k: '@x'\n", "k: '*x'\n",
                          "k: '%x'\n", "k: 'a:'\n", "k: '\"x\"'\n"])

    def test_a_multi_line_string_is_a_literal_block_whose_chomping_follows_its_trailing_line_feeds(self):
        self.assertEqual([self.one(v) for v in ('a\nb', 'a\nb\n', 'a\n\n', ' a\nb')],
                         ['k: |-\n  a\n  b\n', 'k: |\n  a\n  b\n', 'k: |+\n  a\n\n', 'k: |2-\n   a\n  b\n'])

    def test_a_control_character_a_tab_a_nel_and_a_bom_force_a_double_quoted_scalar_with_libyamls_escape(self):
        self.assertEqual([self.one(v) for v in ('a\x01b', 'a\tb', 'a\u0085b', '\ufeffa')],
                         ['k: "a\\x01b"\n', 'k: "a\\tb"\n', 'k: "a\\Nb"\n', 'k: "\\uFEFFa"\n'])

    def test_a_printable_non_ascii_character_is_written_as_itself(self):
        self.assertEqual(self.one('h\u00e9llo \u4e16\u754c'), 'k: h\u00e9llo \u4e16\u754c\n')

    def test_a_long_plain_text_is_never_wrapped(self):
        self.assertEqual(self.one('w ' * 200 + 'w'), 'k: ' + 'w ' * 200 + 'w\n')

    def test_printable_follows_libyamls_ranges_with_unicode_on(self):
        self.assertEqual([self.emit.is_printable(chr(c)) for c in (0x09, 0x0A, 0x7E, 0x7F, 0x85, 0x9F, 0xA0, 0xD7FF, 0xFEFF, 0xFFFD, 0xFFFE, 0x10000)],
                         [False, True, True, False, False, False, True, True, False, True, False, True])

    def test_a_sequence_in_a_mapping_is_not_indented_and_a_nested_mapping_is_indented_two_spaces(self):
        self.assertEqual(self.emit.to_string({'a': [], 'b': {}, 'c': [{'x': 1, 'y': [1, 2]}], 'd': {'e': {'f': 'g'}}}),
                         'a: []\nb: {}\nc:\n- x: 1\n  y:\n  - 1\n  - 2\nd:\n  e:\n    f: g\n')

    def test_a_root_sequence_holds_a_null_a_bool_and_integers_as_plain_scalars(self):
        self.assertEqual(self.emit.to_string([1, 2, None, True]), '- 1\n- 2\n- null\n- true\n')

    def test_an_empty_root_sequence_and_mapping_are_flow_collections(self):
        self.assertEqual((self.emit.to_string([]), self.emit.to_string({})), ('[]\n', '{}\n'))

    def test_a_key_of_128_characters_is_a_simple_key_and_one_of_129_is_not(self):
        self.assertEqual((self.emit.to_string({'x' * 128: 1}), self.emit.to_string({'x' * 129: 1})),
                         ('x' * 128 + ': 1\n', '? ' + 'x' * 129 + '\n: 1\n'))

    def test_a_multi_line_key_is_a_complex_key(self):
        self.assertEqual(self.emit.to_string({'a\nb': 1}), '? |-\n  a\n  b\n: 1\n')

    def test_a_root_literal_that_keeps_its_trailing_lines_has_no_document_end_marker(self):
        self.assertEqual(self.emit.to_string('a\n\n'), '|+\n  a\n\n')

    def test_a_type_the_documents_never_hold_is_refused_not_guessed(self):
        with self.assertRaises(TypeError):
            self.emit.to_string({'k': 1.5})

    def test_the_writer_quotes_a_plain_text_a_yaml_one_one_reader_takes_for_a_timestamp_and_to_string_does_not(self):
        self.assertEqual((self.one('2025-01-01'), self.emit.write_yaml({'k': '2025-01-01'})), ("k: 2025-01-01\n", "k: '2025-01-01'\n"))

    def test_the_writer_leaves_a_literal_blocks_body_and_a_word_alone(self):
        self.assertEqual(self.emit.write_yaml({'a': '2025-01-01\nx', 'b': 'word'}), 'a: |-\n  2025-01-01\n  x\nb: word\n')


class InfraLib(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = importlib.import_module('infra_lib')
        cls.docs = dict(run('infra_lib'))

    def labelled(self, prefix):
        return [(label, data) for label, data in run('infra_lib') if label.startswith(prefix)]

    def test_the_rng_is_xorshift64_with_marsaglias_13_7_17_shifts(self):
        rng = self.lib.Rng(88172645463325252)
        self.assertEqual([rng.next() for _ in range(3)],
                         [8748534153485358512, 3040900993826735515, 3453997556048239312])

    def test_the_breaks_are_lf_nel_ls_ps_in_that_order(self):
        self.assertEqual(self.lib.BREAKS, (('LF', '\n'), ('NEL', NEL), ('LS', LS), ('PS', PS)))

    def test_a_template_with_a_marker_yields_one_document_per_break_and_one_without_yields_itself(self):
        self.assertEqual(list(self.lib.expand([('a', 'x{B}y'), ('b', 'z')])),
                         [('a.LF', 'x\ny'), ('a.NEL', 'x' + NEL + 'y'), ('a.LS', 'x' + LS + 'y'), ('a.PS', 'x' + PS + 'y'), ('b', 'z')])

    def test_the_matrices_are_114_and_2070_templates_and_the_fixtures_are_four_per_marker_and_one_per_markerless_template(self):
        templates = self.lib.matrix() + self.lib.extra_matrix()
        with_marker = sum('{B}' in text for _name, text in templates)
        self.assertEqual((len(self.lib.matrix()), len(self.lib.extra_matrix()), 4 * with_marker + len(templates) - with_marker,
                          len(list(self.lib.all_fixtures()))), (114, 2070, 3174, 3174))

    def test_the_matrix_fixtures_are_the_all_fixtures_labelled_matrix(self):
        self.assertEqual(list(self.lib.matrix_fixtures()), [('matrix#' + name, text) for name, text in self.lib.all_fixtures()])

    def test_the_lf_variant_of_every_matrix_fixture_holds_none_of_the_three_unicode_breaks(self):
        lf = [data for label, data in self.labelled('matrix#') if label.endswith('.LF')]
        self.assertEqual((len(lf), [d for d in lf if any(c.encode() in d for c in (NEL, LS, PS))]), (330, []))

    def test_the_generated_documents_are_40000_rounds_of_the_fixed_seed_and_a_shorter_run_is_its_prefix(self):
        seed = 0x9E37_79B9_7F4A_7C15
        stream = [data for label, data in self.labelled('generated#')]
        self.assertEqual((len(stream), [t.encode() for t in self.lib.generated(seed, 7)], [label for label, _ in self.labelled('generated#')][-1]),
                         (40000, stream[:7], 'generated#39999'))

    def test_the_generated_soup_rounds_use_only_the_characters_of_the_fragments_the_tests_draw_from(self):
        alphabet = set(''.join(self.lib.SOUP))
        even = [data.decode() for index, (_label, data) in enumerate(self.labelled('generated#')[:2000]) if index % 2 == 0]
        self.assertEqual([t for t in even if not set(t) <= alphabet], [])

    def test_the_implicit_key_documents_cover_lengths_1016_to_1030_around_libyamls_1024_in_13_shapes(self):
        keys = self.labelled('implicit_key#')
        lengths = {int(label.split('#')[1].split('.')[0]) for label, _ in keys}
        longest = {label: max(len(run_) for run_ in re.findall(rb'a+', data)) for label, data in keys}
        self.assertEqual((len(keys), sorted(lengths) == list(range(1016, 1031)),
                          [label for label, n in longest.items() if n != int(label.split('#')[1].split('.')[0])]),
                         (195, True, []))

    def test_the_preflight_task_files_are_eight_named_ones_and_the_report_limit_plus_one_running_tasks(self):
        tasks = self.labelled('preflight_task#tsk_run_r')
        self.assertEqual((self.lib.REPORT_LIMIT, len(tasks), tasks[0][0], tasks[-1][0]),
                         (1000, 1001, 'preflight_task#tsk_run_r0', 'preflight_task#tsk_run_r1000'))

    def test_the_team_files_are_1002_ranked_ids_and_two_short_names(self):
        ids = [label.split('#')[1] for label, _ in self.labelled('preflight_team#')]
        self.assertEqual((len(ids), ids[0], ids[1001], ids[1002:]), (1004, 't0000', 't1001', ['a', 'a-b']))

    def test_the_config_ceiling_document_is_exactly_one_mebibyte_of_a_flow_mapping_a_comment_and_spaces(self):
        data = self.docs['preflight_config#ceiling']
        self.assertEqual((len(data), data[:4], set(data[4:])), (1048576, b'{} #', {0x20}))

    def test_the_hostile_document_carries_an_escape_character_after_ten_thousand_characters(self):
        data = self.docs['preflight_singles#hostile']
        self.assertEqual((data.count(b'x'), b'\x1b[31m' in data, data.split(b'\n')[1]), (10000, True, b'status: ['))

    def test_the_depth_bomb_nests_one_hundred_sequences_around_a_zero(self):
        self.assertEqual(self.docs['preflight_singles#bomb'], b'[' * 100 + b'0' + b']' * 100)

    def test_a_task_file_of_the_preflight_family_is_the_nine_fields_with_quoted_timestamps(self):
        self.assertEqual(self.docs['preflight_task#tsk_a'],
                         b"id: tsk_a\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n"
                         b"created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n"
                         b"attempts: 0\nmax_attempts: 3\n")

    def test_the_attachment_task_is_written_by_serde_so_its_timestamps_stay_unquoted(self):
        text = self.docs['preflight_native_task#attached'].decode()
        self.assertEqual((re.search(r'^created_at: (.*)$', text, re.MULTILINE).group(1), 'attachments:\n- bytes.bin\n- bytes.bin\n- ../never-opened\n' in text),
                         ('2025-01-01T00:00:00.000Z', True))

    def test_the_generator_groups_hold_the_counts_each_rust_test_family_has(self):
        counts = {g.__name__: len(list(g())) for g in self.lib._GENERATORS}
        self.assertEqual((sum(counts.values()), counts), (46175, {
            'matrix_fixtures': 3174, 'line_break_singles': 22, 'generated_documents': 40000, 'document_fixtures': 244,
            'document_singles': 8, 'implicit_keys': 195, 'writer_files': 220, 'preflight_task_files': 1009,
            'preflight_team_files': 1004, 'preflight_native_task_files': 6, 'preflight_singles': 7,
            'staged_task_files': 13, 'preflight_running_agent': 1, 'import_batch_state_files': 2,
            'import_batch_team_file': 1, 'anchor_repeats': 5, 'anchor_names': 9, 'anchor_tag_directives': 12,
            'anchor_singles': 14, 'import_checks': 23, 'compatibility_documents': 22, 'preflight_run_task_files': 5,
            'org_template_bundle': 29, 'org_root_identity_files': 9, 'org_template_literals': 26,
            'org_template_line_breaks': 39, 'fs_utils_documents': 18, 'fs_utils_c0_documents': 18,
            'entity_store_files': 21, 'config_store_files': 19}))


class InfraLibFixtures(unittest.TestCase):
    """infra_lib is the first reader of `fixtures/`: the org template bundle is built from those copies."""

    FIXTURES = HERE / 'fixtures'
    AGENT_PREFIX = 'crates__orch-domain__src__org_templates__a-team__agents__'

    @classmethod
    def setUpClass(cls):
        cls.docs = dict(run('infra_lib'))
        cls.agents = sorted(p.name for p in cls.FIXTURES.iterdir() if p.name.startswith(cls.AGENT_PREFIX))

    def test_the_bundle_holds_one_document_per_authored_agent_fixture_plus_the_org_and_its_trimmed_twin(self):
        bundle = [label for label in self.docs if label.startswith('org_bundle#')]
        self.assertEqual((len(self.agents), len(bundle)), (27, 29))

    def test_each_agent_document_carries_the_name_and_the_role_text_of_its_fixture(self):
        for name in self.agents:
            with self.subTest(fixture=name):
                text = (self.FIXTURES / name).read_text(encoding='utf-8')
                document = json.loads(self.docs['org_bundle#agents/' + name[len(self.AGENT_PREFIX):]])
                role = re.search(r'^role: \|(-?)\n((?:  .*\n?|\n)*)\Z', text, re.MULTILINE)
                expected_role = ''.join(line[2:] if line.strip() else line for line in role.group(2).splitlines(True))
                self.assertEqual((document['name'], document['role']),
                                 (re.search(r'^name: "([^"]+)"$', text, re.MULTILINE).group(1),
                                  expected_role.rstrip('\n') + ('' if role.group(1) else '\n')))

    def test_the_backend_eng_agent_is_serde_jsons_pretty_form_in_the_structs_field_order(self):
        self.assertEqual(self.docs['org_bundle#agents/backend-eng.yml'],
                         b'{\n  "name": "backend-eng",\n  "role": "Backend developer",\n  "description": "backend eng",\n'
                         b'  "rules": [],\n  "adapter": "codex",\n  "effort": "high",\n  "skills": [\n    "review",\n'
                         b'    "careful",\n    "feature-dev:feature-dev",\n    "feature-dev:code-explorer"\n  ]\n}')

    def test_the_org_document_is_the_a_team_org_file_in_the_structs_field_order(self):
        org = (self.FIXTURES / 'crates__orch-domain__src__org_templates__a-team__org.yml').read_text(encoding='utf-8')
        scalars = dict(re.findall(r'^(schema_version|name|description|lead): (.*)$', org, re.MULTILINE))
        defaults = dict(re.findall(r'^  (adapter|approval_policy|max_turns|timeout_ms|stall_timeout_ms): (.*)$', org, re.MULTILINE))
        rules = re.search(r'^rules: \[(.*)\]$', org, re.MULTILINE).group(1).split(', ')
        expected = {'schema_version': int(scalars['schema_version']), 'name': scalars['name'], 'lead': scalars['lead'],
                    'description': scalars['description'], 'rules': rules,
                    'defaults': {k: int(v) if v.isdigit() else v for k, v in defaults.items()}}
        self.assertEqual(self.docs['org_bundle#org.yml'].decode(), json.dumps(expected, indent=2))


class InfraLibIsolation(unittest.TestCase):
    """A family reads nothing but its own directory: not the checkout around it, the clock, the environment or the hash seed."""

    # The identity digest sorts its documents, so it cannot see their order; the ordered digest can. The package's
    # expected rows are ordered, so a family must also yield the same documents in the same order everywhere.
    CODE = ('import hashlib, sys\nsys.path.insert(0, sys.argv[1])\nimport infra_lib\n'
            'docs = list(infra_lib.generate())\n'
            'ids = sorted({hashlib.sha256(d).hexdigest() for _l, d in docs})\n'
            'ordered = hashlib.sha256("".join(l + chr(0) + hashlib.sha256(d).hexdigest() + chr(10) for l, d in docs).encode())\n'
            'print(len(docs), len(ids), hashlib.sha256("".join(i + chr(10) for i in ids).encode()).hexdigest(), ordered.hexdigest())\n')

    def generate_in(self, recipes, cwd, env):
        done = subprocess.run([sys.executable, '-B', '-s', '-c', self.CODE, str(recipes)], cwd=cwd, env=env,
                              capture_output=True, text=True, check=False)
        self.assertEqual(done.returncode, 0, done.stderr)
        outputs, documents, identity, ordered = done.stdout.split()
        return int(outputs), int(documents), identity, ordered

    @staticmethod
    def here():
        docs = run('infra_lib')
        ordered = hashlib.sha256(''.join('%s\0%s\n' % (label, hashlib.sha256(data).hexdigest()) for label, data in docs).encode())
        return (*pinned()['infra_lib'], ordered.hexdigest())

    def test_the_identity_is_the_same_under_different_hash_seeds_time_zones_and_locales(self):
        with tempfile.TemporaryDirectory() as cwd:
            seen = {self.generate_in(RECIPES, cwd, {'PATH': os.environ.get('PATH', ''), 'PYTHONHASHSEED': seed, 'TZ': tz,
                                                    'LC_ALL': locale, 'HOME': cwd})
                    for seed, tz, locale in (('0', 'UTC', 'C'), ('1', 'Pacific/Auckland', 'C.UTF-8'), ('31337', 'America/St_Johns', 'C'))}
        self.assertEqual(seen, {self.here()})

    def test_the_identity_is_the_same_from_a_copy_of_the_corpus_directory_alone(self):
        # No checkout around the copy: the family reads `fixtures/` beside its recipes and nothing from the live tree.
        with tempfile.TemporaryDirectory() as tmp:
            copy = Path(tmp) / 'corpus'
            shutil.copytree(HERE, copy, ignore=shutil.ignore_patterns('__pycache__'))
            seen = self.generate_in(copy / 'recipes', tmp, {'PATH': os.environ.get('PATH', ''), 'HOME': tmp})
        self.assertEqual(seen, self.here())

    def test_a_changed_fixture_copy_changes_the_identity_so_the_family_really_reads_the_copies(self):
        with tempfile.TemporaryDirectory() as tmp:
            copy = Path(tmp) / 'corpus'
            shutil.copytree(HERE, copy, ignore=shutil.ignore_patterns('__pycache__'))
            target = copy / 'fixtures' / 'crates__orch-domain__src__org_templates__a-team__agents__backend-eng.yml'
            target.write_text(target.read_text(encoding='utf-8').replace('Backend developer', 'Backend developers'), encoding='utf-8')
            seen = self.generate_in(copy / 'recipes', tmp, {'PATH': os.environ.get('PATH', ''), 'HOME': tmp})
        self.assertNotEqual(seen[2], pinned()['infra_lib'][2])


LIMIT_BYTES, LIMIT_NODES, LIMIT_SCALAR, LIMIT_TAG = 1_048_576, 200_000, 4_194_304, 4_194_304


class Measure:
    """What a YAML budget counts for a document, worked out by hand here for the small subset of YAML the F-2 recipes
    build: a top-level block mapping or sequence whose values are plain or quoted scalars, `&anchor`s, `*alias`es,
    `!tag`s, flow sequences and mappings (also `{*d : 0}`), block sequences of scalars and one-level indented mappings.
    Each node is (nodes, scalar bytes, depth, tag bytes); an alias costs what the anchored node costs. No YAML reader
    is involved, so a recipe cannot agree with itself."""

    TOKEN = re.compile(r'[^ ,\]}]+')
    SCALAR = re.compile(r"'([^']*)'|\"((?:[^\"\\]|\\.)*)\"|[^ ,\]}\n]+(?: +[^ ,\]}\n:]+)*")

    def __init__(self, text):
        self.text, self.at, self.anchors, self.aliases = text, 0, {}, 0

    @staticmethod
    def collection(children):
        return (1 + sum(c[0] for c in children), sum(c[1] for c in children),
                1 + max((c[2] for c in children), default=0), sum(c[3] for c in children))

    @staticmethod
    def scalar(text, tag=''):
        return (1, len(text.encode('utf-8')), 0, len(tag))

    def skip(self):
        while self.text[self.at] == ' ':
            self.at += 1

    def node(self, source):
        self.text, self.at = source, 0
        return self.flow()

    def flow(self):
        text = self.text
        self.skip()
        anchor = tag = None
        while text[self.at] in '&!':
            if text.startswith('!<', self.at):
                end = text.index('>', self.at)
                tag, self.at = text[self.at + 2:end], end + 1
            else:
                end = self.TOKEN.match(text, self.at + 1).end()
                if text[self.at] == '&':
                    anchor = text[self.at + 1:end]
                else:
                    tag = text[self.at:end]
                self.at = end
            self.skip()
        if text[self.at] == '*':
            end = self.TOKEN.match(text, self.at + 1).end()
            name, self.at = text[self.at + 1:end], end
            self.aliases += 1
            return self.anchors[name]
        if text[self.at] in '[{':
            closer = ']' if text[self.at] == '[' else '}'
            self.at += 1
            children = []
            while True:
                self.skip()
                if text[self.at] == closer:
                    self.at += 1
                    break
                children.append(self.flow())
                self.skip()
                if text[self.at] in ',:':
                    self.at += 1
            found = self.collection(children)
            if tag:
                found = (*found[:3], len(tag))
        else:
            match = self.SCALAR.match(text, self.at)
            self.at = match.end()
            value = match.group(1)
            if value is None and match.group(2) is not None:
                value = re.sub(r'\\u([0-9a-fA-F]{4})', lambda m: chr(int(m.group(1), 16)), match.group(2))
            found = self.scalar(match.group(0) if value is None else value, tag or '')
        if anchor:
            self.anchors[anchor] = found
        return found

    def document(self):
        lines = self.text.rstrip('\n').split('\n')
        if lines[0].startswith('- '):
            return self.collection([self.node(line[2:]) for line in lines])
        pairs, i = [], 0
        while i < len(lines):
            key, _colon, rest = lines[i].partition(':')
            pairs.append(self.scalar(key))
            rest = rest[1:]
            if rest:
                pairs.append(self.node(rest))
            else:
                block = []
                while i + 1 < len(lines) and lines[i + 1][:1] in ('-', ' '):
                    i += 1
                    block.append(lines[i])
                if block and block[0].startswith('- '):
                    pairs.append(self.collection([self.node(line[2:]) for line in block]))
                else:
                    sub = []
                    for line in block:
                        k, _colon, v = line.strip().partition(': ')
                        sub += [self.scalar(k), self.node(v)]
                    pairs.append(self.collection(sub))
            i += 1
        return self.collection(pairs)


def measure(document):
    """{'bytes', 'nodes', 'scalar_bytes', 'depth', 'aliases', 'tag_bytes'} of one document (bytes or text)."""
    text = document.decode('utf-8') if isinstance(document, bytes) else document
    counter = Measure(text)
    nodes, scalar_bytes, depth, tag_bytes = counter.document()
    return {'bytes': len(text.encode('utf-8')), 'nodes': nodes, 'scalar_bytes': scalar_bytes, 'depth': depth,
            'aliases': counter.aliases, 'tag_bytes': tag_bytes}


class MeasureOracle(unittest.TestCase):
    """The hand counter against documents whose budgets are worked out on paper (the Rust tests' own arithmetic)."""

    def test_a_flat_mapping_counts_its_keys_and_values_as_nodes_and_its_depth_as_one(self):
        self.assertEqual(measure('a: 1\nb: 2\n'), {'bytes': 10, 'nodes': 5, 'scalar_bytes': 4, 'depth': 1, 'aliases': 0, 'tag_bytes': 0})

    def test_an_alias_costs_what_the_anchored_collection_costs_and_is_counted_once_per_use(self):
        # root 1; keys a, b 2; the sequence 1 + its two scalars 2 = 3; the alias 3.
        self.assertEqual({k: v for k, v in measure('a: &x [1, 2]\nb: *x\n').items() if k != 'bytes'},
                         {'nodes': 9, 'scalar_bytes': 6, 'depth': 2, 'aliases': 1, 'tag_bytes': 0})

    def test_a_tag_adds_its_own_spelling_to_the_tag_bytes_and_a_verbatim_tag_only_its_inside(self):
        self.assertEqual((measure('a: !abc x\n')['tag_bytes'], measure('a: !<t:xy> x\n')['tag_bytes']), (4, 4))

    def test_a_double_quoted_escape_counts_as_the_character_it_decodes_to(self):
        self.assertEqual(measure('a: "\\u00e9\\u00e9"\n')['scalar_bytes'], 5)

    def test_a_block_sequence_under_a_key_is_one_collection_of_its_items(self):
        self.assertEqual(measure('k:\n- x\n- x\n')['nodes'], 5)


class F2Limits(unittest.TestCase):
    """Every limit document sits exactly where its label says, counted by `Measure` and not by the recipe's own constants."""

    # (label of f2, dimension, the value the document must measure)
    EXACT = (
        ('f2_decoder_contract.source_bytes#1048575', 'bytes', LIMIT_BYTES - 1),
        ('f2_decoder_contract.source_bytes#1048576', 'bytes', LIMIT_BYTES),
        ('f2_decoder_contract.source_bytes#1048577', 'bytes', LIMIT_BYTES + 1),
        ('f2_decoder_contract.expanded_nodes#199999', 'nodes', LIMIT_NODES - 1),
        ('f2_decoder_contract.expanded_nodes#200000', 'nodes', LIMIT_NODES),
        ('f2_decoder_contract.expanded_nodes#200001', 'nodes', LIMIT_NODES + 1),
        ('f2_decoder_contract.mapping_keys_count_as_nodes#99989', 'nodes', LIMIT_NODES - 1),
        ('f2_decoder_contract.mapping_keys_count_as_nodes#99990', 'nodes', LIMIT_NODES + 1),
        ('f2_decoder_contract.aliases#63', 'aliases', 63),
        ('f2_decoder_contract.aliases#64', 'aliases', 64),
        ('f2_decoder_contract.aliases#65', 'aliases', 65),
        ('f2_decoder_contract.depth#64', 'depth', 64),
        ('f2_decoder_contract.depth#65', 'depth', 65),
        ('f2_decoder_contract.depth#128', 'depth', 128),
        ('f2_decoder_contract.depth#129', 'depth', 129),
        ('f2_decoder_contract.expanded_scalar_bytes#4194303', 'scalar_bytes', LIMIT_SCALAR - 1),
        ('f2_decoder_contract.expanded_scalar_bytes#4194304', 'scalar_bytes', LIMIT_SCALAR),
        ('f2_decoder_contract.expanded_scalar_bytes#4194305', 'scalar_bytes', LIMIT_SCALAR + 1),
        ('f2_decoder_contract.expanded_scalar_bytes.multibyte#4194304', 'scalar_bytes', LIMIT_SCALAR),
        ('f2_decoder_contract.expanded_scalar_bytes.multibyte#4194306', 'scalar_bytes', LIMIT_SCALAR + 2),
        ('f2_decoder_contract.expanded_scalar_bytes_count_aliased_mapping_keys#4194304', 'scalar_bytes', LIMIT_SCALAR),
        ('f2_decoder_contract.expanded_scalar_bytes_count_aliased_mapping_keys#4194305', 'scalar_bytes', LIMIT_SCALAR + 1),
        ('f2_decoder_contract.tag_bytes#at', 'tag_bytes', LIMIT_TAG),
        ('f2_parity_readers.org_bytes#at', 'bytes', LIMIT_BYTES),
        ('f2_parity_readers.org_bytes#over', 'bytes', LIMIT_BYTES + 1),
        ('f2_parity_readers.org_depth#64', 'depth', 64),
        ('f2_parity_readers.org_depth#65', 'depth', 65),
        ('f2_parity_readers.org_aliases#64', 'aliases', 64),
        ('f2_parity_readers.org_aliases#65', 'aliases', 65),
        ('f2_parity_readers.org_nodes#200000', 'nodes', LIMIT_NODES),
        ('f2_parity_readers.org_nodes#200001', 'nodes', LIMIT_NODES + 1),
        ('source_budget.each_yaml_budget#1048576 bytes', 'bytes', LIMIT_BYTES),
        ('source_budget.each_yaml_budget#1048577 bytes', 'bytes', LIMIT_BYTES + 1),
        ('source_budget.each_yaml_budget#64 aliases', 'aliases', 64),
        ('source_budget.each_yaml_budget#65 aliases', 'aliases', 65),
        ('source_budget.each_yaml_budget#200000 nodes', 'nodes', LIMIT_NODES),
        ('source_budget.each_yaml_budget#200001 nodes', 'nodes', LIMIT_NODES + 1),
        ('source_budget.each_yaml_budget#4194304 expanded bytes', 'scalar_bytes', LIMIT_SCALAR),
        ('source_budget.each_yaml_budget#4194305 expanded bytes', 'scalar_bytes', LIMIT_SCALAR + 1),
        ('source_budget.each_yaml_budget#expanded depth 64', 'depth', 64),
        ('source_budget.each_yaml_budget#expanded depth 65', 'depth', 65),
    )

    @classmethod
    def setUpClass(cls):
        cls.docs = dict(run('f2'))

    def test_each_limit_document_measures_exactly_the_size_the_contract_test_puts_it_at(self):
        for label, dimension, expected in self.EXACT:
            with self.subTest(label=label):
                self.assertEqual(measure(self.docs[label])[dimension], expected)

    def test_the_tag_budget_documents_sit_below_at_and_above_the_shared_allowance(self):
        below, at, over = (measure(self.docs['f2_decoder_contract.tag_bytes#' + name])['tag_bytes'] for name in ('below', 'at', 'over'))
        self.assertEqual((below < LIMIT_TAG, at == LIMIT_TAG, over > LIMIT_TAG), (True, True, True))

    def test_the_tag_budget_refusal_document_carries_exactly_twice_the_tag_allowance(self):
        self.assertEqual(measure(self.docs['f2_decoder_contract.a_tag_budget_refusal#0'])['tag_bytes'], 2 * LIMIT_TAG)

    def test_the_alias_bomb_expands_past_the_node_budget_from_under_one_kilobyte(self):
        bomb = self.docs['f2_decoder_contract.an_alias_bomb#0']
        self.assertEqual((len(bomb) < 1024, measure(bomb)['nodes'] > 100 * LIMIT_NODES), (True, True))

    def test_the_depth_bomb_opens_far_more_flow_sequences_than_any_depth_limit_and_closes_every_one(self):
        # 20,000 deep against limits of 64 and 128: a reader that recurses overflows its stack before it can refuse.
        bomb = self.docs['source_budget.the_depth_bomb#0'].decode('utf-8')
        self.assertEqual((bomb.count('['), bomb.count(']'), bomb.startswith('[' * 20_000)), (20_000, 20_000, True))

    def test_the_unknown_config_at_its_cap_is_exactly_64_kib(self):
        self.assertEqual(len(self.docs['import_preflight_compat.unknown_config_is_inert#at']), 65_536)

    def test_the_budget_and_file_kind_document_is_one_byte_over_a_mebibyte(self):
        self.assertEqual(len(self.docs['import_preflight_compat.budgets_and_file_kind#config comment']), LIMIT_BYTES + 1)


class F2Documents(unittest.TestCase):
    """The structure each f2 test relies on, checked against what the Rust test enumerates rather than the recipe's own code."""

    NONPRINTABLE = ('\u0080', '\u0084', '\u0086', '\u009f', '\ufffe', '\uffff')

    @classmethod
    def setUpClass(cls):
        cls.docs = dict(run('f2'))
        cls.stems = group(run('f2'), pattern=r'#.*')

    def labelled(self, prefix):
        return {label: doc.decode('utf-8') for label, doc in self.docs.items() if label.startswith(prefix)}

    def test_each_enumerating_test_yields_the_number_of_documents_its_table_has(self):
        # 15 boundary documents, 8 organization conversions, 3 line endings, 6 written entities, 10 budget cases, 2 big tasks,
        # 120 BOM matrix rows (5 styles x key/value x single/multi-line x offsets), 41 BOM controls and their 6 unmarked repairs.
        wanted = {'f2_parity_readers.boundary': 15, 'f2_parity_readers.org_conversion': 8, 'f2_parity_readers.line_endings': 3,
                  'f2_parity_readers.written': 6, 'source_budget.each_yaml_budget': 10, 'project_with_big_task': 2,
                  'f2_parity_readers.e50_scalar_bom_matrix': 120, 'f2_parity_readers.e50_bom_controls': 41,
                  'f2_parity_readers.e50_bom_controls.unmarked': 6, 'f2_parity_readers.every_stream_shape': 55}
        self.assertEqual({stem: self.stems[stem] for stem in wanted}, wanted)

    def test_the_bom_matrix_has_every_style_in_equal_number_and_each_document_carries_exactly_one_bom(self):
        matrix = self.labelled('f2_parity_readers.e50_scalar_bom_matrix#')
        styles = {}
        for label in matrix:
            style = label.split('#')[1].split('/')[0]
            styles[style] = styles.get(style, 0) + 1
        self.assertEqual((styles, {doc.count('\ufeff') for doc in matrix.values()}),
                         ({'double': 24, 'single': 24, 'plain': 24, 'literal': 24, 'folded': 24}, {1}))

    def test_the_unmarked_bom_repairs_hold_no_bom_at_all(self):
        self.assertEqual({doc.count('\ufeff') for doc in self.labelled('f2_parity_readers.e50_bom_controls.unmarked#').values()}, {0})

    def test_each_raw_non_printable_character_appears_once_per_document_in_four_spellings_and_never_in_its_escaped_twin(self):
        raw = self.labelled('f2_parity_readers.raw_nonprintable#')
        escaped = self.labelled('f2_parity_readers.raw_nonprintable.escaped#')
        per_char = {c: sum(doc.count(c) for doc in raw.values()) for c in self.NONPRINTABLE}
        self.assertEqual((per_char, {sum(doc.count(c) for c in self.NONPRINTABLE) for doc in raw.values()},
                          sum(doc.count(c) for doc in escaped.values() for c in self.NONPRINTABLE), len(escaped)),
                         ({c: 4 for c in self.NONPRINTABLE}, {1}, 0, 6))

    def test_the_three_line_ending_documents_are_one_text_written_with_lf_crlf_and_cr(self):
        endings = self.labelled('f2_parity_readers.line_endings#')
        texts = {doc.replace('\r\n', '\n').replace('\r', '\n') for doc in endings.values()}
        lines = endings['f2_parity_readers.line_endings#"\\n"'].count('\n')
        self.assertEqual((len(texts), sorted((doc.count('\r\n'), doc.count('\r') - doc.count('\r\n')) for doc in endings.values())),
                         (1, [(0, 0), (0, lines), (lines, 0)]))

    def test_the_written_entities_hold_anchor_and_directive_looking_text_only_inside_a_quoted_or_literal_scalar(self):
        # The documents exist to show that text such as `&first` and `*first` written by the 1.0 writer creates no alias.
        bare = re.compile(r'^(?:[^:]+:|\s*-)\s+[&*%]', re.MULTILINE)
        written = self.labelled('f2_parity_readers.written#')
        # Every entity but the plain agent (which has no prose) carries the look-alike text.
        self.assertEqual(({label for label, doc in written.items() if bare.search(doc)}, [label for label, doc in written.items() if '&first' not in doc]),
                         (set(), ['f2_parity_readers.written#agt_plain.yml']))

    def test_the_big_task_documents_cost_four_bytes_per_label_plus_a_fixed_204_and_nodes_per_label_plus_a_fixed_count(self):
        small, large = (self.docs['project_with_big_task#%d' % n].decode('utf-8') for n in (1000, 190_000))
        fixed = measure(small)['nodes'] - 1000
        self.assertEqual((len(small), len(large), small.count('\n- x'), large.count('\n- x'), measure(large)['nodes'] - 190_000),
                         (4 * 1000 + 204, 4 * 190_000 + 204, 1000, 190_000, fixed))

    def test_a_big_task_of_190000_labels_is_the_largest_multiple_of_ten_thousand_within_the_node_budget(self):
        fixed = measure(self.docs['project_with_big_task#1000'])['nodes'] - 1000
        self.assertEqual((190_000 + fixed <= LIMIT_NODES, 200_000 + fixed <= LIMIT_NODES, 190_000 * 4 + 204 <= LIMIT_BYTES),
                         (True, False, True))

    def test_the_big_task_is_an_ordinary_task_whose_only_unusual_field_is_its_label_list(self):
        keys = re.findall(r'^([a-z_]+):', self.docs['project_with_big_task#1000'].decode('utf-8'), re.MULTILINE)
        self.assertEqual(keys, ['id', 'title', 'status', 'priority', 'labels', 'created_at', 'updated_at', 'attempts', 'max_attempts',
                                'description'])


class F2Emit(unittest.TestCase):
    """f2's own port of the repository writer (`fs_utils::write_yaml`) against hand-derived libyaml output, and against the
    same port in `_infra_emit`, which another family already proves."""

    @classmethod
    def setUpClass(cls):
        cls.f2 = importlib.import_module('f2')
        cls.infra = importlib.import_module('_infra_emit')

    def one(self, value):
        return self.f2._f2_to_yaml({'k': value})

    VALUES = ['', '~', 'null', 'true', 'FALSE', '1', '-12', '0x1F', '012', '1.5', '.inf', 'inf', 'hello', 'v1', "it's", 'a: b', 'a #b',
              ' a', 'a ', '- a', '@x', '*x', '%x', 'a:', '"x"', 'a\nb', 'a\nb\n', 'a\n\n', ' a\nb', 'a\x01b', 'a\tb', 'a\u0085b',
              '\ufeffa', 'h\u00e9llo \u4e16\u754c', 'w ' * 200 + 'w', '2025-01-01', '2025-01-01T00:00:00Z', '1e3', '1_000', '-0', 'yes',
              '<<', '&x', '?', '? x', '|', 'a,b', '[a]', '\U0001f600', 'x' * 200, 'a\r\nb', '1:2', 'a\u0080b']

    def test_a_string_that_would_read_back_as_null_a_bool_or_a_number_is_single_quoted(self):
        values = ['', '~', 'null', 'Null', 'true', 'FALSE', '1', '-12', '0x1F', '012', '1.5', '.inf', '-.inf']
        self.assertEqual([self.one(v) for v in values], ["k: '%s'\n" % v for v in values])

    def test_a_word_that_only_looks_like_a_number_is_left_plain(self):
        self.assertEqual([self.one(v) for v in ('inf', 'hello', 'v1')], ['k: inf\n', 'k: hello\n', 'k: v1\n'])

    def test_a_string_with_a_colon_space_a_space_hash_or_an_indicator_start_is_single_quoted(self):
        values = ['a: b', 'a #b', ' a', 'a ', '- a', '@x', '*x', '%x', 'a:']
        self.assertEqual([self.one(v) for v in values], ["k: '%s'\n" % v for v in values])

    def test_a_multi_line_string_is_a_literal_block_whose_chomping_follows_its_trailing_line_feeds(self):
        self.assertEqual([self.one(v) for v in ('a\nb', 'a\nb\n', 'a\n\n', ' a\nb')],
                         ['k: |-\n  a\n  b\n', 'k: |\n  a\n  b\n', 'k: |+\n  a\n\n', 'k: |2-\n   a\n  b\n'])

    def test_a_control_character_a_tab_a_nel_and_a_bom_force_a_double_quoted_scalar_with_libyamls_escape(self):
        self.assertEqual([self.one(v) for v in ('a\x01b', 'a\tb', 'a\u0085b', '\ufeffa')],
                         ['k: "a\\x01b"\n', 'k: "a\\tb"\n', 'k: "a\\Nb"\n', 'k: "\\uFEFFa"\n'])

    def test_a_long_plain_text_is_never_wrapped(self):
        self.assertEqual(self.one('w ' * 200 + 'w'), 'k: ' + 'w ' * 200 + 'w\n')

    def test_the_writer_quotes_a_plain_text_a_yaml_one_one_reader_takes_for_a_timestamp_and_to_string_does_not(self):
        self.assertEqual((self.one('2025-01-01'), self.f2._f2_write_yaml({'k': '2025-01-01'})), ('k: 2025-01-01\n', "k: '2025-01-01'\n"))

    def test_a_key_of_128_characters_is_a_simple_key_and_one_of_129_is_not(self):
        self.assertEqual((self.f2._f2_to_yaml({'x' * 128: 1}), self.f2._f2_to_yaml({'x' * 129: 1})),
                         ('x' * 128 + ': 1\n', '? ' + 'x' * 129 + '\n: 1\n'))

    def test_a_sequence_in_a_mapping_is_not_indented_and_a_nested_mapping_is_indented_two_spaces(self):
        self.assertEqual(self.f2._f2_to_yaml({'a': [], 'b': {}, 'c': [{'x': 1, 'y': [1, 2]}], 'd': {'e': {'f': 'g'}}}),
                         'a: []\nb: {}\nc:\n- x: 1\n  y:\n  - 1\n  - 2\nd:\n  e:\n    f: g\n')

    def test_printable_follows_libyamls_ranges_with_unicode_on(self):
        self.assertEqual([self.f2._f2_is_printable(chr(c)) for c in (0x09, 0x0A, 0x7E, 0x7F, 0x85, 0x9F, 0xA0, 0xD7FF, 0xFEFF, 0xFFFD, 0xFFFE, 0x10000)],
                         [False, True, True, False, False, False, True, True, False, True, False, True])

    def test_the_port_writes_what_the_infra_port_writes_for_every_value_at_the_root_in_a_mapping_and_in_a_sequence(self):
        shapes = (lambda v: v, lambda v: {'k': v}, lambda v: [v], lambda v: {'a': [{'b': v}], 'c': {'d': v}})
        differing = [(v, i) for v in self.VALUES for i, shape in enumerate(shapes)
                     if self.f2._f2_to_yaml(shape(v)) != self.infra.to_string(shape(v))]
        self.assertEqual(differing, [])

    def test_the_port_writes_what_the_infra_writer_writes_for_every_value(self):
        differing = [v for v in self.VALUES if self.f2._f2_write_yaml({'a': [{'b': v}], 'c': {'d': v}}) != self.infra.write_yaml({'a': [{'b': v}], 'c': {'d': v}})]
        self.assertEqual(differing, [])


class F2Repository(unittest.TestCase):
    """f2 reads the tracked `fixtures/storage/index-recovery` tree of the checkout it runs in (as the Rust test does); the corpus
    keeps public copies of those task files, and nothing else is read."""

    ROOT = HERE.parents[3]
    TREE = Path('fixtures') / 'storage' / 'index-recovery'
    CASES = ('index-absent', 'index-absent-update-order', 'index-disagrees', 'index-malformed', 'index-null', 'index-object')

    @staticmethod
    def labels(root):
        return dict(importlib.import_module('f2').generate(root))

    def first_task(self, root, case):
        base = root / self.TREE / case
        expected = json.loads((base / 'expected.json').read_text(encoding='utf-8'))
        identity = expected['importer_1_1']['task_order'][0]
        return Path(os.path.normpath(base / expected['source'] / '.orchestry' / 'tasks' / (identity + '.yml')))

    def test_the_default_root_is_the_checkout_this_directory_sits_in(self):
        self.assertEqual(self.labels(self.ROOT), dict(run('f2')))

    def test_the_first_task_file_of_each_damaged_index_case_is_byte_equal_to_its_public_fixture_copy(self):
        for case in self.CASES:
            with self.subTest(case=case):
                path = self.first_task(self.ROOT, case)
                copy = HERE / 'fixtures' / '__'.join(path.relative_to(self.ROOT).parts)
                self.assertEqual(path.read_bytes(), copy.read_bytes())

    def test_a_changed_task_file_changes_only_the_document_built_from_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # the damaged-index cases and the storage-v1 trees some of them point at (`../../../storage-v1/...`)
            for tree in (self.TREE, Path('fixtures') / 'storage-v1'):
                shutil.copytree(self.ROOT / tree, root / tree)
            target = self.first_task(root, 'index-malformed')
            target.write_text(target.read_text(encoding='utf-8').replace('"title": "', '"title": "Altered ', 1), encoding='utf-8')
            changed = self.labels(root)
        base = dict(run('f2'))
        self.assertEqual(sorted(label for label in base if changed[label] != base[label]),
                         ['import_index_reference.a_changed_payload_or_membership_is_caught#index-malformed'])

    def test_a_checkout_without_the_tree_fails_loudly_instead_of_yielding_fewer_documents(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                self.labels(Path(tmp))

    CODE = ('import hashlib, sys\nsys.path.insert(0, sys.argv[1])\nimport f2\n'
            'docs = list(f2.generate())\n'
            'ids = sorted({hashlib.sha256(d).hexdigest() for _l, d in docs})\n'
            'ordered = hashlib.sha256("".join(l + chr(0) + hashlib.sha256(d).hexdigest() + chr(10) for l, d in docs).encode())\n'
            'print(len(docs), len(ids), hashlib.sha256("".join(i + chr(10) for i in ids).encode()).hexdigest(), ordered.hexdigest())\n')

    def generate_in(self, cwd, env):
        done = subprocess.run([sys.executable, '-B', '-s', '-c', self.CODE, str(RECIPES)], cwd=cwd, env=env,
                              capture_output=True, text=True, check=False)
        self.assertEqual(done.returncode, 0, done.stderr)
        outputs, documents, identity, ordered = done.stdout.split()
        return int(outputs), int(documents), identity, ordered

    def test_the_documents_and_their_order_are_the_same_under_different_hash_seeds_time_zones_locales_and_directories(self):
        docs = run('f2')
        ordered = hashlib.sha256(''.join('%s\0%s\n' % (label, hashlib.sha256(data).hexdigest()) for label, data in docs).encode()).hexdigest()
        with tempfile.TemporaryDirectory() as cwd:
            seen = {self.generate_in(cwd, {'PATH': os.environ.get('PATH', ''), 'PYTHONHASHSEED': seed, 'TZ': tz, 'LC_ALL': locale, 'HOME': cwd})
                    for seed, tz, locale in (('0', 'UTC', 'C'), ('1', 'Pacific/Auckland', 'C.UTF-8'), ('31337', 'America/St_Johns', 'C'))}
        self.assertEqual(seen, {(*pinned()['f2'][:2], pinned()['f2'][2], ordered)})


class Controls(unittest.TestCase):
    """`controls.tsv`: the 284 explicit-limit rows (key, document sha256, entry, variant, parameters) that follow the default rows
    of the plans. The values of a control are the frozen limits the capture's reader ran with, so what is checked here is that
    each row is well formed, names a document the recipes generate, and (for the f2 boundary documents) sits where the Rust
    test that made it puts its limit: at the document's size and one under."""

    KINDS = {('shared', 'with'): 75, ('shared', 'scratch'): 58, ('organization', 'scratch'): 40, ('strict', 'scratch'): 78,
             ('importer_check', 'with'): 31, ('importer_decode', 'with'): 2}
    PARAMETERS = {('shared', 'with'): ('source_bytes', 'nodes', 'scalar_bytes', 'tag_bytes', 'depth', 'aliases'),
                  ('shared', 'scratch'): ('source_bytes', 'nodes', 'scalar_bytes', 'tag_bytes', 'depth', 'aliases', 'ledger'),
                  ('organization', 'scratch'): ('walk', 'read'), ('strict', 'scratch'): ('walk', 'read'),
                  ('importer_check', 'with'): ('bytes', 'depth', 'nodes', 'aliases', 'expanded_bytes'),
                  ('importer_decode', 'with'): ('bytes', 'depth', 'nodes', 'aliases', 'expanded_bytes')}
    FAMILIES = ('core_lib', 'e47', 'infra_lib', 'e48', 'f2')
    DEFAULTS = {'source_bytes': LIMIT_BYTES, 'nodes': LIMIT_NODES, 'scalar_bytes': LIMIT_SCALAR, 'tag_bytes': LIMIT_TAG, 'depth': 128,
                'aliases': 64}

    @classmethod
    def setUpClass(cls):
        text = (HERE / 'controls.tsv').read_text(encoding='utf-8')
        cls.text = text
        cls.rows = [line.split('\t') for line in text.split('\n')[:-1]]
        cls.generated = {}
        for family in cls.FAMILIES:
            for label, data in run(family):
                cls.generated.setdefault(hashlib.sha256(data).hexdigest(), (family, label))

    @staticmethod
    def parameters(row):
        return dict((name, int(value)) for name, value in (part.split('=') for part in row[4].split(';')))

    def test_the_file_ends_with_a_line_feed_and_every_row_has_five_tab_separated_fields(self):
        self.assertEqual((self.text.endswith('\n'), '\r' in self.text, {len(row) for row in self.rows}), (True, False, {5}))

    def test_there_are_284_controls_split_75_58_40_78_31_and_2_by_entry_and_variant(self):
        counts = {}
        for row in self.rows:
            counts[(row[2], row[3])] = counts.get((row[2], row[3]), 0) + 1
        self.assertEqual((len(self.rows), counts), (284, self.KINDS))

    def test_every_key_is_unique_and_so_is_its_ordinal(self):
        self.assertEqual((len({row[0] for row in self.rows}), len({int(row[0].split(':')[1]) for row in self.rows})), (284, 284))

    def test_a_key_is_c_ordinal_the_first_twelve_hex_digits_of_its_document_and_the_reader_the_row_drives(self):
        # The importer readers are named for the function the importer calls.
        names = {'importer_check': 'importer.check_yaml', 'importer_decode': 'importer.decode_yaml'}
        bad = [row[0] for row in self.rows
               if not re.fullmatch(r'C:[0-9]+:%s:%s' % (row[1][:12], re.escape(names.get(row[2], '%s.%s' % (row[2], row[3])))), row[0])]
        self.assertEqual(bad, [])

    def test_every_document_digest_is_a_full_lower_case_sha256(self):
        self.assertEqual([row[0] for row in self.rows if not re.fullmatch(r'[0-9a-f]{64}', row[1])], [])

    def test_each_kind_of_control_carries_exactly_its_own_parameters_in_order_and_each_value_is_an_unsigned_64_bit_integer(self):
        bad = []
        for row in self.rows:
            names = tuple(part.split('=')[0] for part in row[4].split(';'))
            values = [part.split('=')[1] for part in row[4].split(';')]
            if names != self.PARAMETERS[(row[2], row[3])] or not all(v.isdigit() and v == str(int(v)) and int(v) < 2**64 for v in values):
                bad.append(row[0])
        self.assertEqual(bad, [])

    def test_every_control_names_a_document_the_recipes_of_this_series_generate(self):
        self.assertEqual([row[0] for row in self.rows if row[1] not in self.generated], [])

    # the f2 boundary documents (BOUNDARY_DOCS order) and the dimension each tests, with its size worked out by hand:
    # `a: 1\nb: 2` is 9 bytes (no final line feed); `a: é\n` 6; `a: &x [1, 2]\nb: *x\n` 9 nodes; `a: &x [1]\nb: &y [*x, *x]\nc: *y\n`
    # 16 nodes (root, 3 keys, 2 for a, 5 for b, 5 for c's alias of b); `ab: cd\n` and `é: ü\n` 4 scalar bytes; `a: &x abc\nb: *x\nc: *x\n`
    # 12 (3 keys + 3 copies of abc); the escaped `a: "éé"` 5 (a + 2 x 2); `a: [1]\n` depth 2; `a: &x [1]\nb: [*x]\n` depth 3;
    # two and one aliases; `a: !abc x\n` 4 tag bytes and, because a tag costs the shared reader one more node, 4 nodes;
    # `a: &y !abc x\nb: *y\n` 8 tag bytes (two copies).
    BOUNDARY = {0: (('source_bytes', 9),), 1: (('source_bytes', 6),), 3: (('nodes', 9),), 4: (('nodes', 16),),
                5: (('scalar_bytes', 4),), 6: (('scalar_bytes', 4),), 7: (('scalar_bytes', 12),), 8: (('scalar_bytes', 5),),
                9: (('depth', 2),), 10: (('depth', 3),), 11: (('aliases', 2),), 12: (('aliases', 1),),
                13: (('tag_bytes', 4), ('nodes', 4)), 14: (('tag_bytes', 8),)}

    def test_the_hand_worked_sizes_of_the_boundary_documents_match_the_hand_counter(self):
        docs = dict(run('f2'))
        names = {'source_bytes': 'bytes'}
        wrong = []
        for index, limits in self.BOUNDARY.items():
            for dimension, size in limits:
                counted = measure(docs['f2_parity_readers.boundary#%d' % index])
                # a tag costs the shared reader one node more than the value alone; the counter counts the value only
                expected = size - 1 if (index, dimension) == (13, 'nodes') else size
                if counted[names.get(dimension, dimension)] != expected:
                    wrong.append((index, dimension))
        self.assertEqual(wrong, [])

    def test_each_f2_boundary_document_has_as_many_controls_at_its_size_as_one_under_it_in_the_dimension_it_tests(self):
        docs = dict(run('f2'))
        by_document = {}
        for row in self.rows:
            if (row[2], row[3]) == ('shared', 'with'):
                by_document.setdefault(row[1], []).append(self.parameters(row))
        wrong = []
        for index, limits in self.BOUNDARY.items():
            document = hashlib.sha256(docs['f2_parity_readers.boundary#%d' % index]).hexdigest()
            for dimension, size in limits:
                # the contract default and the strict preset's own values (tag_bytes 0, depth 64) are not probes of this document
                ignored = {self.DEFAULTS[dimension], {'tag_bytes': 0, 'depth': 64}.get(dimension, self.DEFAULTS[dimension])}
                seen = {}
                for params in by_document.get(document, []):
                    if params[dimension] not in ignored:
                        seen[params[dimension]] = seen.get(params[dimension], 0) + 1
                if set(seen) != {size - 1, size} or seen[size - 1] != seen[size]:
                    wrong.append((index, dimension, seen))
        self.assertEqual(wrong, [])

    def test_a_boundary_control_varies_one_dimension_and_leaves_the_others_at_the_contract_or_the_strict_preset(self):
        docs = dict(run('f2'))
        tested = {hashlib.sha256(docs['f2_parity_readers.boundary#%d' % i]).hexdigest(): {d for d, _s in limits}
                  for i, limits in self.BOUNDARY.items()}
        stray = []
        for row in self.rows:
            if (row[2], row[3]) == ('shared', 'with') and row[1] in tested:
                params = self.parameters(row)
                moved = {name for name, value in params.items() if value != self.DEFAULTS[name]}
                # the strict preset is `tag_bytes = 0, depth = 64`; anything else off the default must be the tested dimension
                if params['tag_bytes'] == 0:
                    moved -= {'tag_bytes'} | ({'depth'} if params['depth'] == 64 else set())
                if not moved <= tested[row[1]]:
                    stray.append(row[0])
        self.assertEqual(stray, [])


US = '\x1f'
SLOT_CLASSES = {'U': 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'l': 'abcdefghijklmnopqrstuvwxyz', 'd': '0123456789', 'x': '0123456789abcdef'}


def tail_templates():
    """The (template, slots) pairs of tail_templates.jsonl.xz, read here and not through tail.py."""
    text = lzma.decompress((RECIPES / 'tail_templates.jsonl.xz').read_bytes()).decode('utf-8')
    return [(record['t'], record['s']) for record in map(json.loads, text.split('\n')[:-1])]


def tail_rows():
    """(template index, seed) of each row of tail_docs.tsv."""
    return [tuple(map(int, line.split('\t'))) for line in (RECIPES / 'tail_docs.tsv').read_text(encoding='utf-8').split('\n')[:-1]]


def slot_problems(template, slots, text):
    """What is wrong with a rendered document, judged only from the template's text and each slot's declared shape.

    Walks the document against the template: the text between slots must be there unchanged, every token must have the
    length and the character classes of its shape (a shape letter U, l, d or x is a class; any other shape character is kept
    as it is), a digit-run token never starts with 0, a stamp is a well-formed instant, and a slot used twice is rendered
    the same both times. Returns (problems, {slot: token}).
    """
    problems, tokens, pos = [], {}, 0
    parts = template.split(US)
    for position, part in enumerate(parts):
        if position % 2 == 0:
            if not text.startswith(part, pos):
                return problems + ['the text between slots changed at offset %d' % pos], tokens
            pos += len(part)
            continue
        index = int(part)
        kind, shape = slots[index].split(':', 1)
        if kind == 'T':
            _rank, frac = shape.split(':')
            width = 20 + (int(frac) + 1 if int(frac) else 0)
            token = text[pos:pos + width]
            pattern = r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d' + (r'\.\d{%d}' % int(frac) if int(frac) else '') + 'Z'
            if not re.fullmatch(pattern, token):
                problems.append('slot %d: %r is not a stamp with %s fraction digits' % (index, token, frac))
        else:
            token = text[pos:pos + len(shape)]
            for char, got in zip(shape, token):
                if char in SLOT_CLASSES:
                    if got not in SLOT_CLASSES[char]:
                        problems.append('slot %d: %r is not of class %s' % (index, got, char))
                elif got != char:
                    problems.append('slot %d: %r is not the literal %r' % (index, got, char))
            if len(token) != len(shape):
                problems.append('slot %d: token %r is shorter than shape %r' % (index, token, shape))
            if kind == 'N' and token[:1] == '0':
                problems.append('slot %d: a digit run starts with 0' % index)
        if tokens.setdefault(index, token) != token:
            problems.append('slot %d is rendered two ways' % index)
        pos += len(token)
    if pos != len(text):
        problems.append('%d characters follow the last part of the template' % (len(text) - pos))
    return problems, tokens


class TailRender(unittest.TestCase):
    """_tail_render.py against vectors worked out from its documented rules, not copied from a document."""

    @classmethod
    def setUpClass(cls):
        cls.tail_render = importlib.import_module('_tail_render')

    def test_a_shape_takes_one_character_per_letter_from_the_sha256_stream_of_seed_slot_and_block_zero(self):
        # sha256(b'7/2/0') starts with the bytes 160, 145, 135, 171, 27 ...; 160 % 26 = 4 is E, 145 % 26 = 15 is p,
        # 135 % 10 = 5 is 1 ... : U maps a byte to A-Z, l to a-z, d to 0-9, x to a hex digit, and a - _ / . stay as written.
        self.assertEqual(self.tail_render.token('I:Ulldd-_x/.', 7, 2), 'Epf17-_b/.')

    def test_a_shape_longer_than_one_digest_goes_on_with_the_stream_of_the_next_block(self):
        # 32 bytes per block: characters 33 to 40 come from sha256(b'7/2/1'), so the 40 letters are not a repeat of the first 32.
        token = self.tail_render.token('I:' + 'U' * 40, 7, 2)
        self.assertEqual(token, 'EPFPBQQJGBFYUINMQFZLZUQRXGSKYYANQLNHKIDB')
        self.assertNotEqual(token[32:], token[:8])

    def test_a_uuid_shape_is_lower_case_hex_with_its_dashes_in_place(self):
        self.assertEqual(self.tail_render.token('U:xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx', 1234, 0),
                         '2e18f9e3-9323-44e5-2018-085d7038e211')

    def test_a_digit_run_that_would_start_with_zero_starts_with_one_plus_that_digit_mod_nine(self):
        # sha256(b'99/3/0') starts 110, 53, 100, 136, 55: the digits 0, 3, 0, 6, 5; the leading 0 becomes 1 + 0 % 9 = 1.
        self.assertEqual(self.tail_render.token('N:ddddd', 99, 3), '13065')

    def test_a_digit_run_never_starts_with_zero_and_keeps_its_length_for_any_seed_and_slot(self):
        for seed in range(300):
            for slot in range(3):
                token = self.tail_render.token('N:dddd', seed, slot)
                self.assertTrue(re.fullmatch(r'[1-9]\d{3}', token), (seed, slot, token))

    def test_a_stamp_is_the_epoch_of_2025_plus_a_seeded_offset_and_sixty_seconds_per_rank_with_its_fraction(self):
        # n = first four bytes of sha256(b'5/ts') = 695115163; n % 20,000,000 = 15,115,163 s after 2025-01-01T00:00:00,
        # which is 2025-06-24T22:39:23; one rank later is a minute later; (n >> 3) % 1000 = 395 are the milliseconds.
        self.assertEqual((self.tail_render.token('T:0:0', 5, 0), self.tail_render.token('T:1:3', 5, 0)),
                         ('2025-06-24T22:39:23Z', '2025-06-24T22:40:23.395Z'))

    def test_a_stamp_ignores_its_slot_number_so_two_slots_of_one_rank_are_the_same_instant(self):
        self.assertEqual({self.tail_render.token('T:2:3', 5, slot) for slot in range(6)}, {'2025-06-24T22:41:23.395Z'})

    def test_an_unknown_slot_kind_is_refused_instead_of_rendered_as_text(self):
        with self.assertRaises(ValueError):
            self.tail_render.token('Q:ddd', 0, 0)

    def test_the_same_slot_is_the_same_token_and_a_different_slot_or_seed_is_another_one(self):
        tokens = {(seed, slot): self.tail_render.token('I:' + 'l' * 12, seed, slot) for seed in range(4) for slot in range(4)}
        self.assertEqual(len(set(tokens.values())), 16)
        self.assertEqual(tokens[(2, 3)], self.tail_render.token('I:' + 'l' * 12, 2, 3))

    def test_render_puts_each_slot_back_between_its_literal_text_and_encodes_the_document_as_utf_8(self):
        template = 'caf\u00e9 ' + US + '0' + US + ' / ' + US + '1' + US + ' / ' + US + '0' + US + ' \u2713'
        got = self.tail_render.render(template, ['I:Ulldd-_x/.', 'N:ddddd'], 7)
        first = self.tail_render.token('I:Ulldd-_x/.', 7, 0)
        second = self.tail_render.token('N:ddddd', 7, 1)
        self.assertEqual(got, ('caf\u00e9 %s / %s / %s \u2713' % (first, second, first)).encode('utf-8'))

    def test_a_template_without_a_slot_renders_to_its_own_bytes_whatever_the_seed(self):
        template = 'id: tsk_1\ntitle: caf\u00e9\n'
        self.assertEqual({self.tail_render.render(template, [], seed) for seed in (0, 1, 2658)}, {template.encode('utf-8')})


class TailTemplates(unittest.TestCase):
    """The shipped templates and rows, read without tail.py."""

    @classmethod
    def setUpClass(cls):
        cls.templates = tail_templates()
        cls.rows = tail_rows()

    def test_there_are_2510_templates_and_2658_rows_of_which_582_use_a_template_without_a_slot(self):
        slotless = {i for i, (text, _slots) in enumerate(self.templates) if US not in text}
        self.assertEqual((len(self.templates), len(self.rows), len(slotless), sum(1 for index, _seed in self.rows if index in slotless)),
                         (2510, 2658, 582, 582))

    def test_the_slots_of_all_templates_are_3016_identifiers_706_paths_201_uuids_187_digit_runs_3175_stamps_and_one_file_name(self):
        kinds = {}
        for _text, slots in self.templates:
            for slot in slots:
                kinds[slot[0]] = kinds.get(slot[0], 0) + 1
        self.assertEqual(kinds, {'I': 3016, 'P': 706, 'U': 201, 'N': 187, 'T': 3175, 'R': 1})

    def test_row_n_has_seed_n_so_a_seed_names_its_document(self):
        self.assertEqual([seed for _index, seed in self.rows], list(range(2658)))

    def test_every_row_names_a_template_and_every_template_is_used_by_a_row(self):
        used = {index for index, _seed in self.rows}
        self.assertEqual((min(used), max(used), len(used)), (0, len(self.templates) - 1, len(self.templates)))

    def test_every_template_alternates_literal_text_and_slot_numbers_that_are_exactly_the_slots_it_declares(self):
        bad = []
        for index, (text, slots) in enumerate(self.templates):
            parts = text.split(US)
            if len(parts) % 2 == 0 or not all(p.isdigit() for p in parts[1::2]) or {int(p) for p in parts[1::2]} != set(range(len(slots))):
                bad.append(index)
        self.assertEqual(bad, [])

    def test_a_slot_shape_holds_only_class_letters_and_the_punctuation_of_a_path_so_no_original_character_is_kept(self):
        # A shape character that is not a class letter is written into the document as it is. An identifier, a file
        # name or a path may keep - _ . / and the wildcard *; a uuid keeps its dashes; a digit run, nothing; no letter or
        # digit of an original token can be named by a shape.
        allowed = {'I': set('Uld-_'), 'R': set('Ul.'), 'P': set('Uld-_./*'), 'U': set('x-'), 'N': set('d')}
        bad = [(kind, shape) for _text, slots in self.templates for kind, shape in (s.split(':', 1) for s in slots)
               if kind != 'T' and not set(shape) <= allowed[kind]]
        self.assertEqual(bad, [])

    def test_a_stamp_slot_names_a_rank_and_no_instant(self):
        stamps = {slot for _text, slots in self.templates for slot in slots if slot[0] == 'T'}
        self.assertTrue(all(re.fullmatch(r'T:\d+:[03]', s) for s in stamps), sorted(stamps)[:5])

    def test_the_template_text_holds_no_machine_path_and_no_private_citation(self):
        text = '\n'.join(template for template, _slots in self.templates)
        self.assertEqual((PRIVATE.search(text.encode('utf-8')), Provenance.PRIVATE_CITATION.search(text)), (None, None))


class TailDocuments(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.templates = tail_templates()
        cls.rows = tail_rows()
        cls.docs = run('tail')

    def test_tail_yields_one_document_per_row_in_row_order_labelled_by_the_seed(self):
        self.assertEqual([label for label, _data in self.docs], ['tail#%d' % seed for _index, seed in self.rows])

    def test_the_document_of_a_row_is_its_template_rendered_with_the_seed_of_that_row(self):
        render = importlib.import_module('_tail_render').render
        wrong = [seed for (index, seed), (_label, data) in zip(self.rows, self.docs) if data != render(*self.templates[index], seed)]
        self.assertEqual(wrong, [])

    def test_every_document_is_its_template_with_each_slot_replaced_by_a_token_of_the_declared_length_and_classes(self):
        bad = {}
        for (index, seed), (_label, data) in zip(self.rows, self.docs):
            template, slots = self.templates[index]
            problems, _tokens = slot_problems(template, slots, data.decode('utf-8'))
            if problems:
                bad[seed] = problems[:2]
        self.assertEqual(bad, {})

    def test_a_document_of_a_template_without_slots_is_that_template_byte_for_byte(self):
        mismatched = [seed for (index, seed), (_label, data) in zip(self.rows, self.docs)
                      if US not in self.templates[index][0] and data != self.templates[index][0].encode('utf-8')]
        self.assertEqual(mismatched, [])

    def test_every_document_is_valid_utf_8_with_no_slot_delimiter_left_in_it(self):
        undecodable = []
        for label, data in self.docs:
            try:
                data.decode('utf-8')
            except UnicodeDecodeError:
                undecodable.append(label)
        self.assertEqual((undecodable, [label for label, data in self.docs if US.encode() in data]), ([], []))

    def test_slots_of_one_document_that_share_a_rank_and_fraction_are_one_instant_and_each_rank_is_a_minute_later(self):
        bad = []
        for (index, seed), (_label, data) in zip(self.rows, self.docs):
            template, slots = self.templates[index]
            _problems, tokens = slot_problems(template, slots, data.decode('utf-8'))
            by_rank = {}
            for slot, token in tokens.items():
                kind, shape = slots[slot].split(':', 1)
                if kind == 'T' and shape.endswith(':3'):
                    by_rank.setdefault(int(shape.split(':')[0]), set()).add(token)
            if any(len(stamps) != 1 for stamps in by_rank.values()):
                bad.append((seed, 'two instants of one rank'))
                continue
            when = {rank: datetime.datetime.strptime(next(iter(stamps))[:19], '%Y-%m-%dT%H:%M:%S') for rank, stamps in by_rank.items()}
            first = min(when, default=None)
            if any(when[rank] - when[first] != datetime.timedelta(seconds=60 * (rank - first)) for rank in when):
                bad.append((seed, 'ranks are not a minute apart'))
        self.assertEqual(bad, [])

    def test_distinct_identifier_slots_of_one_document_get_distinct_tokens(self):
        checked, same = 0, []
        for (index, seed), (_label, data) in zip(self.rows, self.docs):
            template, slots = self.templates[index]
            _problems, tokens = slot_problems(template, slots, data.decode('utf-8'))
            long = [tokens[i] for i, slot in enumerate(slots) if slot.startswith('I:') and len(slot) >= 2 + 7]
            checked += len(long)
            if len(set(long)) != len(long):
                same.append(seed)
        self.assertEqual((same, checked > 1000), ([], True))

    def test_tail_yields_no_document_that_an_earlier_family_yields_and_all_2658_of_its_documents_differ(self):
        ids = lambda family: {hashlib.sha256(data).hexdigest() for _label, data in run(family)}
        earlier = ids('core_lib') | ids('e47') | ids('infra_lib') | ids('e48') | ids('f2')
        self.assertEqual((len(ids('tail')), len(ids('tail') & earlier)), (2658, 0))


class TailIsolation(unittest.TestCase):
    """tail reads nothing but its own directory: not the checkout around it, the clock, the environment or the hash seed."""

    CODE = ('import hashlib, sys\nsys.path.insert(0, sys.argv[1])\nimport tail\n'
            'docs = list(tail.generate())\n'
            'ids = sorted({hashlib.sha256(d).hexdigest() for _l, d in docs})\n'
            'ordered = hashlib.sha256("".join(l + chr(0) + hashlib.sha256(d).hexdigest() + chr(10) for l, d in docs).encode())\n'
            'print(len(docs), len(ids), hashlib.sha256("".join(i + chr(10) for i in ids).encode()).hexdigest(), ordered.hexdigest())\n')

    def generate_in(self, recipes, cwd, env):
        done = subprocess.run([sys.executable, '-B', '-s', '-c', self.CODE, str(recipes)], cwd=cwd, env=env,
                              capture_output=True, text=True, check=False)
        self.assertEqual(done.returncode, 0, done.stderr)
        outputs, documents, identity, ordered = done.stdout.split()
        return int(outputs), int(documents), identity, ordered

    @staticmethod
    def here():
        docs = run('tail')
        ordered = hashlib.sha256(''.join('%s\0%s\n' % (label, hashlib.sha256(data).hexdigest()) for label, data in docs).encode())
        return (*pinned()['tail'], ordered.hexdigest())

    def test_the_identity_and_the_order_are_the_same_under_different_hash_seeds_time_zones_and_locales(self):
        with tempfile.TemporaryDirectory() as cwd:
            seen = {self.generate_in(RECIPES, cwd, {'PATH': os.environ.get('PATH', ''), 'PYTHONHASHSEED': seed, 'TZ': tz,
                                                    'LC_ALL': locale, 'HOME': cwd})
                    for seed, tz, locale in (('0', 'UTC', 'C'), ('1', 'Pacific/Auckland', 'C.UTF-8'), ('31337', 'America/St_Johns', 'C'))}
        self.assertEqual(seen, {self.here()})

    def test_the_identity_and_the_order_are_the_same_from_a_copy_of_the_recipes_directory_alone(self):
        with tempfile.TemporaryDirectory() as tmp:
            copy = Path(tmp) / 'recipes'
            shutil.copytree(RECIPES, copy, ignore=shutil.ignore_patterns('__pycache__'))
            seen = self.generate_in(copy, tmp, {'PATH': os.environ.get('PATH', ''), 'HOME': tmp})
        self.assertEqual(seen, self.here())

    def test_a_changed_seed_in_the_row_file_changes_the_identity_so_the_family_really_reads_its_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            copy = Path(tmp) / 'recipes'
            shutil.copytree(RECIPES, copy, ignore=shutil.ignore_patterns('__pycache__'))
            rows = (copy / 'tail_docs.tsv').read_text(encoding='utf-8').split('\n')
            rows[0] = '0\t99999'
            (copy / 'tail_docs.tsv').write_text('\n'.join(rows), encoding='utf-8')
            seen = self.generate_in(copy, tmp, {'PATH': os.environ.get('PATH', ''), 'HOME': tmp})
        self.assertNotEqual(seen[2], pinned()['tail'][2])


class TailProvenance(unittest.TestCase):
    def test_tail_has_no_rust_pin_row_and_its_header_names_no_rust_file_because_no_public_generator_exists(self):
        header = header_of(RECIPES / 'tail.py') + header_of(RECIPES / '_tail_render.py')
        self.assertEqual(([r for r in pin_rows() if r['recipe'] in ('tail', '_tail_render')], re.findall(r'crates/\S+\.rs', header)), ([], []))

    def test_the_two_tail_modules_import_nothing_but_the_standard_library_and_each_other(self):
        allowed = {'datetime', 'hashlib', 'json', 'lzma', 'pathlib', '_tail_render'}
        for name in ('tail.py', '_tail_render.py'):
            with self.subTest(module=name):
                tree = ast.parse((RECIPES / name).read_text(encoding='utf-8'))
                imported = {a.name.split('.')[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
                imported |= {n.module.split('.')[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
                self.assertEqual(imported - allowed, set())


def audit(corpus, *arguments):
    environment = {'PATH': os.environ.get('PATH', '/usr/bin:/bin'), 'HOME': str(corpus), 'TMPDIR': str(corpus)}
    return subprocess.run([sys.executable, '-I', '-B', str(corpus / 'audit_tail.py'), *arguments],
                          capture_output=True, text=True, env=environment, cwd=corpus)


class TailSourceMap(unittest.TestCase):
    def test_the_audit_accepts_the_committed_map_of_every_template(self):
        self.assertEqual(audit(HERE, 'check').returncode, 0)

    def test_the_per_template_map_has_one_row_for_each_template_in_order(self):
        rows = (RECIPES / 'tail_template_sources.tsv').read_text(encoding='utf-8').split('\n')[:-1]
        self.assertEqual([r.split('\t')[0] for r in rows], [str(i) for i in range(2510)])

    def test_the_pin_table_names_one_full_commit_and_a_full_blob_for_every_cited_path(self):
        head, *rows = (RECIPES / 'tail_source_pins.tsv').read_text(encoding='utf-8').split('\n')[:-1]
        self.assertEqual((re.fullmatch(r'# commit [0-9a-f]{40}', head) is not None,
                          all(re.fullmatch(r'[^\t]+\t[0-9a-f]{40}', r) for r in rows), len(rows)), (True, True, 203))

    @unittest.skipUnless(os.environ.get('E54_SOURCE_REPO'), 'E54_SOURCE_REPO names no clone: the cited lines are not checked')
    def test_every_cited_line_is_in_the_blob_of_the_pinned_public_commit(self):
        self.assertEqual(audit(HERE, 'check', os.environ['E54_SOURCE_REPO']).returncode, 0)

    def refused(self, name, old, new, *arguments):
        """stderr of `audit_tail.py check` on a copy of the corpus in which `old` is replaced by `new` in recipes/<name>."""
        with tempfile.TemporaryDirectory() as scratch:
            corpus = Path(scratch) / 'corpus'
            shutil.copytree(HERE, corpus, ignore=shutil.ignore_patterns('fixtures', '__pycache__'))
            path = corpus / 'recipes' / name
            data = path.read_bytes()
            data = lzma.decompress(data) if name.endswith('.xz') else data
            self.assertIn(old, data)
            data = data.replace(old, new, 1)
            path.write_bytes(lzma.compress(data) if name.endswith('.xz') else data)
            result = audit(corpus, 'check', *arguments)
        return result.stderr if result.returncode else 'ACCEPTED'

    def test_a_template_that_retains_an_unexplained_word_fails_the_audit(self):
        self.assertIn('template 0: a retained fragment is not in the source map', self.refused('tail_templates.jsonl.xz', b'"t": "', b'"t": "zq-unlisted '))

    def test_a_per_template_row_that_differs_from_its_template_fails_the_audit(self):
        self.assertIn('template 0: per-template source map differs', self.refused('tail_template_sources.tsv', b'0\t910,', b'0\t911,'))

    def test_a_cited_path_without_a_pin_fails_the_audit(self):
        self.assertIn('cited path .github/workflows/ci.yml has no pin', self.refused('tail_source_pins.tsv', b'.github/workflows/ci.yml\t', b'.github/workflows/ci.yml.x\t'))

    @unittest.skipUnless(os.environ.get('E54_SOURCE_REPO'), 'E54_SOURCE_REPO names no clone: the cited lines are not checked')
    def test_a_cited_line_that_does_not_contain_its_fragment_fails_the_audit_against_a_clone(self):
        self.assertIn('.github/workflows/ci.yml:319 does not contain', self.refused('tail_sources.tsv', b'ci.yml",318]', b'ci.yml",319]', os.environ['E54_SOURCE_REPO']))

def header_of(path):
    return ast.get_docstring(ast.parse(path.read_text(encoding='utf-8')), clean=False) or ''


def pin_rows():
    rows = []
    for line in (RECIPES / 'rust_source_pins.tsv').read_text(encoding='utf-8').split('\n')[:-1]:
        recipe, path, blob, commit, ref, items = line.split('\t')
        rows.append({'recipe': recipe, 'path': path, 'blob': blob, 'commit': commit, 'ref': ref, 'items': items})
    return rows


def expand_braces(text):
    """`a/{b,c}.rs` -> `a/b.rs`, `a/c.rs` (one level, which is all the module headers use)."""
    match = re.search(r'\{([^{}]*)\}', text)
    if match is None:
        return [text]
    return [out for alt in match.group(1).split(',')
            for out in expand_braces(text[:match.start()] + alt + text[match.end():])]


class Provenance(unittest.TestCase):
    PRIVATE_CITATION = re.compile(r'22a617686|capture commit', re.IGNORECASE)

    def test_no_recipe_or_readme_cites_a_commit_that_is_on_no_public_ref_or_the_capture_commit(self):
        for path in (*RECIPES.glob('*.py'), HERE / 'README.md'):
            with self.subTest(path=path.name):
                self.assertIsNone(self.PRIVATE_CITATION.search(path.read_text(encoding='utf-8')))

    def test_every_pin_row_has_a_full_blob_and_commit_id_a_ref_that_is_main_or_a_pull_request_and_items(self):
        for row in pin_rows():
            with self.subTest(recipe=row['recipe'], path=row['path']):
                self.assertTrue(re.fullmatch(r'[0-9a-f]{40}', row['blob']) and re.fullmatch(r'[0-9a-f]{40}', row['commit'])
                                and re.fullmatch(r'main|pull/[0-9]+', row['ref']) and row['items'] != '')

    def test_every_pinned_recipe_is_a_module_of_this_directory(self):
        modules = {p.stem for p in RECIPES.glob('*.py')}
        self.assertEqual(sorted({row['recipe'] for row in pin_rows()} - modules), [])

    def test_no_pin_row_repeats_a_recipe_path_and_ref(self):
        keys = [(r['recipe'], r['path'], r['ref']) for r in pin_rows()]
        self.assertEqual(len(keys), len(set(keys)))

    def test_every_rust_file_a_slice_two_module_header_names_has_a_pin_row_for_that_recipe(self):
        for recipe in ('e47', 'e48', '_e48_writer'):
            with self.subTest(recipe=recipe):
                named = set(re.findall(r'crates/[A-Za-z0-9_./-]+\.rs', header_of(RECIPES / (recipe + '.py'))))
                pinned_paths = {r['path'] for r in pin_rows() if r['recipe'] == recipe}
                self.assertEqual((sorted(named - pinned_paths), sorted(pinned_paths - named)), ([], []))

    def test_every_rust_file_a_slice_three_b_module_header_names_has_a_pin_row_for_that_recipe(self):
        # infra_lib names several files in one brace group (`{mod,tests}.rs`); each member is its own pin row.
        for recipe in ('infra_lib', '_infra_emit'):
            with self.subTest(recipe=recipe):
                named = set()
                for text in re.findall(r'crates/[A-Za-z0-9_./{},-]+\.rs', header_of(RECIPES / (recipe + '.py'))):
                    named |= set(expand_braces(text))
                pinned_paths = {r['path'] for r in pin_rows() if r['recipe'] == recipe}
                self.assertEqual((sorted(named - pinned_paths), sorted(pinned_paths - named)), ([], []))

    def test_every_rust_file_the_f2_header_names_has_a_pin_row_and_every_item_a_row_lists_is_named_in_the_header(self):
        # The f2 header names its sources by file name (the directory is the row's path) and lists the items it ports.
        header = header_of(RECIPES / 'f2.py')
        rows = [row for row in pin_rows() if row['recipe'] == 'f2']
        words = set(re.findall(r'[A-Za-z0-9_]+', header))
        self.assertEqual((sorted(set(re.findall(r'\b[a-z0-9_]+\.rs\b', header)) - {os.path.basename(r['path']) for r in rows}),
                          sorted({os.path.basename(r['path']) for r in rows} - set(re.findall(r'\b[a-z0-9_]+\.rs\b', header))),
                          sorted(item for r in rows for item in r['items'].split(',') if item not in words)), ([], [], []))

    def test_the_f2_header_defines_project_with_big_task_itself_and_pins_no_row_for_it(self):
        items = {item for row in pin_rows() if row['recipe'] == 'f2' for item in row['items'].split(',')}
        self.assertEqual(('project_with_big_task' in header_of(RECIPES / 'f2.py'), 'project_with_big_task' in items), (True, False))

    def test_the_f2_pin_rows_are_the_slice_four_rows_in_the_accepted_order_between_the_emitter_and_infra_lib_rows(self):
        recipes = [row['recipe'] for row in pin_rows()]
        first, last = recipes.index('f2'), len(recipes) - 1 - recipes[::-1].index('f2')
        self.assertEqual((recipes[first - 1], recipes[last + 1], last - first + 1), ('_infra_emit', 'infra_lib', 10))

    def test_the_core_lib_header_cites_the_same_blobs_the_pin_rows_do(self):
        inline = dict(re.findall(r'(crates/[A-Za-z0-9_./-]+\.rs)(?: \(mod tests\))?\s+([0-9a-f]{40})',
                                 header_of(RECIPES / 'core_lib.py')))
        rows = {r['path']: r['blob'] for r in pin_rows() if r['recipe'] == 'core_lib'}
        self.assertEqual(inline, rows)

    def test_the_emitter_ports_and_the_writer_built_on_them_are_named_in_the_third_party_notices(self):
        notices = NOTICES.read_text(encoding='utf-8')
        for module in ('_e48_libyaml.py', '_e48_writer.py', '_infra_emit.py'):
            with self.subTest(module=module):
                self.assertIn(module, notices)

    def test_the_f2_emitter_and_writer_sections_are_named_in_the_third_party_notices(self):
        notices = NOTICES.read_text(encoding='utf-8')
        self.assertEqual((notices.count('the emitter section of `f2.py`'), notices.count('the writer section of `f2.py`')), (1, 1))

    def test_the_registry_crates_the_emitter_port_names_are_the_ones_the_public_cargo_lock_pins(self):
        lock = (HERE.parents[3] / 'Cargo.lock').read_text(encoding='utf-8')
        named = re.findall(r'^  (serde_yaml_ng|unsafe-libyaml) (\S+)\s+\(sha256 ([0-9a-f]{64})\)', header_of(RECIPES / '_infra_emit.py'),
                           re.MULTILINE)
        locked = [(name, version, checksum) for name, version, checksum in re.findall(
            r'name = "(serde_yaml_ng|unsafe-libyaml)"\nversion = "([^"]+)"\nsource = "[^"]+"\nchecksum = "([0-9a-f]{64})"', lock)]
        self.assertEqual((len(named), sorted(named)), (2, sorted(locked)))

    def test_the_third_party_notices_carry_each_upstream_licence_text_once_with_its_copyright_lines(self):
        notices = NOTICES.read_text(encoding='utf-8')
        self.assertEqual((notices.count('Copyright (c) 2006-2016 Kirill Simonov\n\nPermission is hereby granted'),
                          notices.count('Copyright 2016-2024 David Tolnay\n\nPermission is hereby granted')), (1, 1))


@unittest.skipUnless(os.environ.get('E54_SOURCE_REPO'),
                     'E54_SOURCE_REPO names no clone of the public repository: the pinned blobs are not checked')
class RustSources(unittest.TestCase):
    """Each pin row against a clone of the public repository (set E54_SOURCE_REPO to a bare or normal clone)."""

    @classmethod
    def setUpClass(cls):
        cls.repo = os.environ['E54_SOURCE_REPO']

    def git(self, *args):
        done = subprocess.run(['git', '-C', self.repo, *args], capture_output=True, check=False)
        return done.returncode, done.stdout

    def test_every_pinned_blob_is_the_blob_at_its_path_in_its_commit_and_defines_every_item_the_row_lists(self):
        for row in pin_rows():
            with self.subTest(recipe=row['recipe'], path=row['path']):
                code, out = self.git('rev-parse', '%s:%s' % (row['commit'], row['path']))
                self.assertEqual((code, out.decode().strip()), (0, row['blob']))
                _code, source = self.git('cat-file', 'blob', row['blob'])
                text = source.decode('utf-8')
                missing = [i for i in row['items'].split(',') if i != '-'
                           and not re.search(r'\b(?:fn|const|static|struct)\s+%s\b' % re.escape(i), text)]
                self.assertEqual(missing, [])


if __name__ == '__main__':
    unittest.main()
