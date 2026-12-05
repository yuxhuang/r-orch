#!/usr/bin/env python3
"""Tests of the synthetic E54 corpus recipes: determinism, pinned identities, structure and privacy.

python3 -I scripts/ci/t21-e54/corpus/test_recipes.py

No Rust, network, clock or private input is used; every document comes from the recipe modules. One test class
(RustSources) also checks the pinned Rust blobs against a clone of the public repository, and only when
E54_SOURCE_REPO names one; without it that class is skipped, loudly.
"""
import ast
import hashlib
import importlib
import json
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
        files = [*RECIPES.glob('*.py'), RECIPES / 'rust_source_pins.tsv', HERE / 'family_identities.tsv',
                 HERE / 'README.md']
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
        # The capture assigns 2,142 to e48: infra_lib (slice 3b of this series, which orders after e48) yields 32 of the 2,174.
        shared = self.ids('core_lib') | self.ids('e47')
        self.assertEqual((len(self.ids('e48') & shared), len(self.ids('e48') - shared)), (502, 2174))

    def test_the_documents_infra_lib_shares_with_core_lib_and_e47_leave_the_45225_the_capture_assigned_to_it(self):
        # 195 of its 45,729 distinct documents are core_lib's and 309 more are e47's; the other 45,225 are infra_lib's,
        # and 32 of those are also documents e48 yields.
        earlier = self.ids('core_lib') | self.ids('e47')
        infra = self.ids('infra_lib')
        self.assertEqual((len(infra & self.ids('core_lib')), len((infra & self.ids('e47')) - self.ids('core_lib')),
                          len(infra - earlier), len((self.ids('e48') - earlier) & infra)), (195, 309, 45225, 32))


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
