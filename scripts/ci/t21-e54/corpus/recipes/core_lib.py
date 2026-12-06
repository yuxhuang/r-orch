"""Documents the orch-core library unit tests hand to the YAML readers.

Every generator below is a byte-for-byte port of a Rust test generator. The Rust sources are public at the head
of draft PR #627 (commit 9d7c62f34e0c32f066fc7425e3f014d0f879f13d); the files are cited by git blob id so the
citation survives a rebase or a squash:

  crates/orch-core/src/definition_yaml/line_separator_tests.rs  9aefeac6601a40bb3ca2ec227bfe0aea1c6862ac
  crates/orch-core/src/definition_yaml/elision_tests.rs         b0f56744c9c24f42e76a4fcb8a3d1ec498a809d7
  crates/orch-core/src/definition_yaml/line_breaks.rs           c24c31c5ac37cf5eeaa633c4f48ddaa98bbd454e
  crates/orch-core/src/definition_yaml/budget_tests.rs          f6f3c6b41f5cae81435145addcf40eb90b4bf6e0
  crates/orch-core/src/definition_yaml.rs (mod tests)           444bce3f0a67aeee09c04700974ebc5c2504e22c

They were not on `main` when this file was written; they are on the open reader PRs. A port is correct only if its documents hash to the
identities the readers saw (see `family_identities.tsv` and README.md), not because it matches the Rust text.

line_separator_tests.rs:
  Rng / quoted_body / block_body / scalar_value / generated_document / generated_corpus
    -> generated_documents_read_as_1_0_reads_them_or_are_refused (each document and its
       control, the same text with `x` for every LS and PS)
  a_raw_ls_or_ps_in_a_quoted_value_reads_as_1_0_reads_it (16 templates x {LS, PS})
  a_raw_ls_or_ps_in_a_block_value_reads_as_1_0_reads_it (8 templates x {LS, PS})
  a_block_header_is_not_a_pipe_or_an_angle_bracket_in_a_key_a_comment_or_a_tag (12 x 2)
  a_raw_ls_or_ps_that_cannot_be_proven_is_refused_by_name (26 templates x {LS, PS})
  the_corrected_text_keeps_a_byte_order_mark_a_nel_and_every_other_byte
  the_refusal_names_the_rule_and_does_not_quote_the_document
  tight_documents -> the_shared_reader_refuses_exactly_one_byte_over_its_allowance
                     and the_strict_reader_refuses_exactly_one_byte_over_either_of_its_allowances
  scratch_documents -> each_scanners_charge_is_the_tight_one_under_the_shared_and_strict_readers
  a_value_longer_than_its_source_is_read_not_refused
  the_allowance_at_the_readers_ceiling_is_under_a_gibibyte_and_a_text_that_long_is_read
  directive_refusal_survives_shared_correction_and_preserves_scalar_text
  the_default_entry_points_take_their_allowance_from_the_length_read

definition_yaml/elision_tests.rs:
  column_zero_mapping_values_preserve_legacy_folding
  elision_keeps_tabs_folding_anchors_properties_and_separators
  source_sized_elision_fits_and_one_byte_short_refuses

definition_yaml/line_breaks.rs:
  TEMPLATES / lf_twin / fixtures
    -> a_raw_nel_reads_as_its_lf_twin_and_as_1_0_wherever_1_0_reads_it (fixtures and twins)
    -> the_ordinary_readers_read_a_raw_ls_or_ps_as_1_0_reads_it_or_refuse_it
  an_escape_is_two_ascii_characters_and_stays_data
  a_raw_nel_between_pairs_and_in_flow_gaps_reads_what_1_0_reads
  the_limits_and_the_bytes_read_are_those_of_the_original

definition_yaml/budget_tests.rs:
  the_source_limit_counts_a_leading_bom_and_the_documents_are_read_without_it
  the_read_pipeline_builds_its_value_with_the_budgeted_decoder
  the_strict_reader_names_the_rule_it_refused_under
  original_source_limit_is_separate_from_growing_correction_scratch
  scalar_and_tag_refusals_explain_the_shared_and_strict_migration

definition_yaml.rs mod tests:
  document_end_before_first_document_is_syntax
  invalid_legacy_syntax_cannot_become_a_default_config
  yaml_bytes_resolve_merge_keys_without_reading_a_file
  yaml_bytes_reject_oversized_input_before_parsing
  yaml_bytes_reject_invalid_utf8_with_the_source_name
  yaml_bytes_enforce_the_alias_cap
  yaml_bytes_enforce_the_expanded_node_budget
  the_signed_repeat_is_refused_before_the_decoder_builds_a_value
  the_repeat_is_refused_ahead_of_the_budgets_that_come_after_it
  unique_anchors_aliases_and_merges_are_preserved
  anchor_looking_text_is_not_a_definition
  the_definition_reader_refuses_a_repeat_and_says_why
  no_unique_anchor_document_is_refused_for_having_many_anchors
"""

LS = "\u2028"
PS = "\u2029"
NEL = "\u0085"
BOM = "\ufeff"

MASK = 0xFFFFFFFFFFFFFFFF

# definition_yaml.rs constants the generators below use.
MAX_YAML_READ_SIZE = 1024 * 1024
MAX_YAML_ALIASES = 64
# YamlLimits::SHARED.source_bytes
SHARED_SOURCE_BYTES = 1_048_576


class Rng:
    """`struct Rng(u64)`: xorshift64, wrapping."""

    def __init__(self, seed):
        self.state = seed

    def next(self):
        s = self.state
        s ^= (s << 13) & MASK
        s ^= s >> 7
        s ^= (s << 17) & MASK
        self.state = s
        return s

    def below(self, n):
        return self.next() % n

    def pick(self, of):
        return of[self.below(len(of))]


# ---------------------------------------------------------------------------------------------
# The generated corpus: 20,000 documents, those holding an LS or a PS, and their controls.

_QUOTED_PARTS = [
    "a", "b", "xy", " ", "  ", "\t", "\n", "\n  ", "\n    ", "\r\n  ", "\r", LS, PS, LS, PS,
    NEL, "é", "#", ":", "-", ",", "[", "]", "{", "}", "---", "...", "\u00a0", "\U0001d11e",
]
_QUOTED_PARTS_SINGLE = _QUOTED_PARTS + ["''", "''"]
_QUOTED_PARTS_DOUBLE = _QUOTED_PARTS + [
    "\\\\", "\\L", "\\P", "\\N", "\\_", "\\x41", "\\u2028", "\\U0001D11E", "\\n",
    "\\\n  ", "\\\r\n  ", "\\\"", "\\t", "\\ ", "\\0", "\\e", "\\/",
]

_BLOCK_PARTS = [
    "a", "b b", " ", "  x", "\n", "\n ", "\n  ", "\n\n", LS, PS, "é", "#", "- ", ": ", NEL,
    "\r\n", "\r", "\n\n ", "t\tu",
]

_BLOCK_HEADERS = ["|", ">", "|-", ">+", "|2", "|+", ">-"]
_PLAIN_SCALARS = ["plain", "1", "true", "~", "a b"]


def quoted_body(rng, single):
    parts = _QUOTED_PARTS_SINGLE if single else _QUOTED_PARTS_DOUBLE
    n = 1 + rng.below(8)
    return "".join(rng.pick(parts) for _ in range(n))


def block_body(rng, indent):
    pad = " " * indent
    n = 1 + rng.below(6)
    out = [pad]
    for _ in range(n):
        out.append(rng.pick(_BLOCK_PARTS).replace("\n", "\n" + pad))
    out.append("\n")
    return "".join(out)


def scalar_value(rng, depth):
    single = rng.below(2) == 0
    q = "'" if single else '"'
    which = rng.below(9)
    if which in (0, 1):
        return q + quoted_body(rng, single) + q
    if which == 2:
        return "!!str " + q + quoted_body(rng, single) + q
    if which == 3:
        header = rng.pick(_BLOCK_HEADERS)
        return header + "\n" + block_body(rng, 2 + 2 * depth).rstrip()
    if which == 4:
        return "[" + q + quoted_body(rng, single) + q + ", c]"
    if which == 5:
        return "a" + rng.pick([LS, PS]) + "b"
    if which == 6:
        return rng.pick(_PLAIN_SCALARS)
    if which == 7:
        return "&x " + q + quoted_body(rng, single) + q
    body = quoted_body(rng, single)
    return q + body + q + " # c" + rng.pick(["", LS, "d"])


def generated_document(rng):
    out = []
    if rng.below(8) == 0:
        out.append(BOM)
    if rng.below(12) == 0:
        out.append(rng.pick(["---\n", "%YAML 1.1\n---\n", "# c\n"]))
    for i in range(1 + rng.below(4)):
        which = rng.below(10)
        if which == 0:
            key = "'k%d%s'" % (i, rng.pick(["", LS]))
        elif which == 1:
            key = '"k%d"' % i
        else:
            key = "k%d" % i
        shape = rng.below(6)
        if shape == 0:
            out.append("%s:\n  n%d: %s\n" % (key, i, scalar_value(rng, 1)))
        elif shape == 1:
            out.append("%s:\n  - %s\n  - z\n" % (key, scalar_value(rng, 1)))
        else:
            out.append("%s: %s\n" % (key, scalar_value(rng, 0)))
        if rng.below(10) == 0:
            out.append(rng.pick(["*x\n", "z: *x\n", "# n\n"]))
    return "".join(out)


def generated_corpus():
    rng = Rng(0xDEAD_BEEF_CAFE_F00D)
    docs = (generated_document(rng) for _ in range(20_000))
    return [doc for doc in docs if LS in doc or PS in doc]


def _generated_documents():
    for i, doc in enumerate(generated_corpus()):
        yield "generated_documents#%d" % i, doc
        # The same document with an ordinary letter for each LS and PS: the control.
        yield "generated_documents.control#%d" % i, doc.replace(LS, "x").replace(PS, "x")


# ---------------------------------------------------------------------------------------------
# The hand-written template matrices of line_separator_tests.rs.

QUOTED_VALUE_TEMPLATES = [
    "k: 'a{B}b'\n",
    "k: 'a{B} b'\n",
    "k: 'a {B}b'\n",
    "k: 'a \t{B}\t b'\n",
    "k: '{B}ab'\n",
    "k: 'ab{B}'\n",
    "k: '{B}'\n",
    "k: 'a{B}\n  b'\n",
    "k: 'a\n  {B}b'\n",
    'k: "a{B} b"\n',
    'k: "a\\\n  {B}b"\n',
    "- 'x{B}y'\n",
    "k: ['a{B} b', c]\n",
    "a:\n  b: 'p{B} q'\n  c: 1\n",
    "a: &x 'p{B} q'\nb: *x\n",
    "k: 'it''s{B} \"q\" \\ done'\n",
]

BLOCK_VALUE_TEMPLATES = [
    "k: |-\n  a{B}  b\nj: 1\n",
    "k: |\n  a{B}  b\nj: 1\n",
    "k: >\n  a{B}  b\nj: 1\n",
    "k: |\n  a{B}\n  b\n",
    "k: |\n  {B}\nj: 1\n",
    "k: |+\n  a\n  {B}\n\nj: 1\n",
    "- k: |-\n    a{B}    b\n  j: 1\n",
    "k: |2-\n   x{B}   y\n",
]

BLOCK_HEADER_TEMPLATES = [
    "a|#b: |\n  t{B}  d\nz: 1\n",
    '"a |#b": |-\n  t{B}  d\nz: 1\n',
    "'a |#b': >\n  t{B}  d\nz: 1\n",
    '"a > # b >": >2\n   t{B}   d\nz: 1\n',
    '"a |": | # c |\n  t{B}  d\nz: 1\n',
    "k: | # c | d\n  t{B}  d\nz: 1\n",
    "k: |  # |\n  t{B}  d\nz: 1\n",
    '"a |#b": &x |\n  t{B}  d\nz: *x\n',
    '- "a |#b": |\n    t{B}    d\n  z: 1\n',
    '- |\n  t{B}  d\n- "a |#b": 1\n',
    "--- |\n  t{B}  d\n",
    "k:\n  # | >\n\n  |\n  t{B}  d\nz: 1\n",
]

REFUSED_TEMPLATES = [
    "k: a{B}b\n",
    "k: a{B}\n  b\n",
    "'a{B}b': v\n",
    '"a{B} b": v\n',
    "{'a{B}b': 1}\n",
    "? 'a{B}b'\n: v\n",
    "# c{B}d\nk: v\n",
    "k: v # c{B}\n",
    "k: 'v' # c{B}d\n",
    "%YAML 1.1{B}---\nk: v\n",
    "a: 1{B}b: 2\n",
    "a: [1,{B}2]\n",
    "a: 1\n...{B}",
    "k: | # c{B}  a\n  x\n",
    "k: |{B}  a\n",
    "k: >\n  a\n{B}  b\n",
    "k: |-\n  {B}#\nj: 1\n",
    "k: 'a{B}--- b'\n",
    'k: "a\\{B}b"\n',
    "'a{B}b'\n",
    "k: 'unterminated{B}\n",
    "k: [1, 2{B}\n",
    "k: 'a{B}b'\nj: [1, 2\n",
    "k: 'a{B}\u0001b'\n",
    'k: "a\u0007{B}b"\n',
    "k: |\n  a{B}\u0001b\n",
]


def _templates(name, templates):
    for b in (LS, PS):
        for i, template in enumerate(templates):
            yield "%s#%s%d" % (name, "ls" if b == LS else "ps", i), template.replace("{B}", b)


def tight_documents():
    """`fn tight_documents()`: one document per term that can be the tight one."""
    return [
        "[" * 40 + "'a%sb'" % LS + "]" * 40,
        "k: '%s%s'\n" % ('"\\ ' * 600, LS),
        "k: 'a%sb'\nj: 'x%s  y'\n" % (LS, NEL),
        "k: |\n  %s%s\n  tail\n" % ("t\t" * 300, LS),
        "".join("k%d: 'a%s b'\n" % (i, PS) for i in range(200)),
        "k: a%s  b\n" % NEL,
        "k: v\n",
    ]


def scratch_documents():
    """`fn scratch_documents()`: one per scanner and longest-working-string shape."""
    return [
        ("quoted", "k: '%s%s'\nj: 1\n" % ("a  " * 200, LS)),
        ("quoted escapes", 'k: "%s%s"\n' % ("\\L" * 200, LS)),
        ("quoted breaks", 'k: "a%s%s  b"\nj: 1\n' % (LS, "\n" * 200)),
        ("block", "k: |\n  %s%s\n\n\n  tail\n" % ("t\t" * 200, LS)),
        ("block breaks", "k: >+\n  a%s\n%s  b\nj: 1\n" % (PS, "\n" * 300)),
    ]


def _line_separator_singletons():
    # the_corrected_text_keeps_a_byte_order_mark_a_nel_and_every_other_byte
    for i, text in enumerate([
        "%sk: 'a%sb'\nj: 'c%s  d'\n" % (BOM, LS, NEL),
        "k: 'a%sb' # a comment\nj:%s  1\n" % (LS, NEL),
        'k: "a\\x41\\u00e9\\n%s b"\nj: |\n  l%s  m\n' % (PS, NEL),
        "a: !!str 'p%s q'\nb: [\"x%sy\"]\n" % (LS, PS),
    ]):
        yield "the_corrected_text_keeps_a_byte_order_mark_a_nel_and_every_other_byte#%d" % i, text

    # the_refusal_names_the_rule_and_does_not_quote_the_document
    yield (
        "the_refusal_names_the_rule_and_does_not_quote_the_document#0",
        "k: synthetic-marker-4711%sx\n" % LS,
    )

    for i, doc in enumerate(tight_documents()):
        yield "tight_documents#%d" % i, doc

    for name, doc in scratch_documents():
        yield "scratch_documents#%s" % name, doc

    # a_value_longer_than_its_source_is_read_not_refused
    for i, body in enumerate([
        "\\L\\L\\L\\L\\L\\L%sx" % LS,
        "%s\\P\\P\\P\\P\\P\\P\\P\\P" % PS,
        "\\L%s\\P" % LS,
    ]):
        yield (
            "a_value_longer_than_its_source_is_read_not_refused#%d" % i,
            'k: "%s"\nj: 1\n' % body,
        )

    # the_allowance_at_the_readers_ceiling_is_under_a_gibibyte_and_a_text_that_long_is_read
    tail = "%s'\n" % LS
    # Rust `str::len` is a byte count: the LS of the tail is three bytes.
    quoted = SHARED_SOURCE_BYTES - len(b"k: '") - len(tail.encode("utf-8"))
    yield "the_allowance_at_the_readers_ceiling#0", "k: '%s%s" % ("q" * quoted, tail)

    # directive_refusal_survives_shared_correction_and_preserves_scalar_text
    for i, doc in enumerate([
        "%%TAG !e! tag:example.com,2000:\n---\nk: 'a%sb'\n" % LS,
        "k: 'a%s%%TAG b'\n" % LS,
        "k: |\n  a%s  %%TAG b\n" % LS,
    ]):
        yield "directive_refusal_survives_shared_correction#%d" % i, doc

    # the_default_entry_points_take_their_allowance_from_the_length_read
    yield "the_default_entry_points_take_their_allowance#0", "k: 'a%sb'\n" % LS


# ---------------------------------------------------------------------------------------------
# elision_tests.rs

ELISION_COLUMN_ZERO = [
    "note: 'a\nb'\n",
    "note: 'a\n\n\nb'\n",
    'note: "a\n\\/b\nc"\n',
    "? k\n: &a 'x\ny'\n",
]

ELISION_KEPT = [
    "a:\n   b: 'x\n    \ty\nz'\n",
    "a:\n   b: 'x\n    \t\nz'\n",
    "note: 'a\n---x\nb'\n",
    "note: 'a\nb' # c\n",
    "note: &a 'x\ny'\nother: *a\n",
    "? k\n: 'x\ny'\n",
    "{a: b}: 'x\ny'\n",
    "note: 'a\r\nb'\r\n",
    "%snote: 'a%sb'\n" % (BOM, NEL),
    'note: "a\n\\x41\\L\nb\\\nc"\n',
    "note: 'a\nb%sc\nd'\n" % LS,
    "note: 'a\n b\nc'\nnext: 'd\ne'\n",
]

ELISION_REFUSED = [
    "a:\n    b: 'x\n  y\nz'\n",
    "note: 'a\n\tb\nc'\n",
    "a:\n   b: 'x\n \t\nz'\n",
    "note: 'a\nb' x\n",
    "note: &a 'x\ny'\nother: &a z\n",
]


def _elision_documents():
    for i, text in enumerate(ELISION_COLUMN_ZERO):
        yield "column_zero_mapping_values_preserve_legacy_folding#%d" % i, text
    for i, text in enumerate(ELISION_KEPT + ELISION_REFUSED):
        yield "elision_keeps_tabs_folding_anchors_properties_and_separators#%d" % i, text
    # source_sized_elision_fits_and_one_byte_short_refuses
    for i, text in enumerate([
        "note: 'a\n%s'\n" % ("x\n" * 10_000),
        "a:\n%sb: 'x\ny\n'\n" % (" " * 5_000),
        "".join("k%d: 'x\ny'\n" % i for i in range(120)),
    ]):
        yield "source_sized_elision_fits_and_one_byte_short_refuses#%d" % i, text


# ---------------------------------------------------------------------------------------------
# line_breaks.rs

LINE_BREAK_TEMPLATES = [
    "k: 'a{B}b'\n",
    'k: "a{B}b"\n',
    "k: 'a{B} b'\n",
    "k: 'a\n  {B}b'\n",
    "k: 'a{B}\n  b'\n",
    "k: a{B}b\n",
    "k: ab{B}\n",
    "k: a{B}\n  b\n",
    "- 'a{B}b'\n",
    "k: ['a{B}b', c]\n",
    "'a{B}b': v\n",
    "a{B}b: v\n",
    "? 'a{B}\n  b'\n: v\n",
    "k: |\n  a{B}b\n",
    "k: |\n  a{B}\n  b\n",
    "k: |-\n  a\n  {B}\n  b\n",
    "k: >\n  a{B}b\n",
    "k: >+\n  a{B}\n\n",
    "k: | # c{B}  a\n",
    "k:{B}v\n",
    "a: 1{B}b: 2\n",
    "a: 1 {B}\nb: 2\n",
    "a: 1 # c{B}b: 2\n",
    "# c{B}d\na: 1\n",
    "{B}a: 1\n",
    "a: 1\n{B}\nb: 2\n",
    "a: 1\n{B}",
    "---{B}a: 1\n",
    "%YAML 1.1{B}---\na: 1\n",
    "a:\n  b: 1{B}  c: 2\n",
    "a: [1,{B}2]\n",
    "a: {b: 1,{B}c: 2}\n",
    "a: &x{B}1\nb: *x\n",
    "a: &x\n  p: 1{B}  q: 2\nb:\n  <<: *x\n",
    "- - a{B}  - b\n",
    'k: "a\\{B}  b"\n',
    "k: 'a\r{B}b'\n",
    "k: 'a\r\n{B}b'\n",
    "k: 'a{B}\r\nb'\n",
    "k: 'a{B}{B}b'\n",
    "k: 'a\r\r{B}b'\n",
    "%sk: 'a{B}b'\n" % BOM,
    "%sa: 1{B}b: 2\n" % BOM,
]


def lf_twin(text):
    """`fn lf_twin`: each NEL and each lone CR as the LF it is to libyaml."""
    return (
        text.replace("\r\n", "\u0001")
        .replace("\r", "\n")
        .replace(NEL, "\n")
        .replace("\u0001", "\r\n")
    )


def _line_break_documents():
    for i, template in enumerate(LINE_BREAK_TEMPLATES):
        text = template.replace("{B}", NEL)
        yield "a_raw_nel_reads_as_its_lf_twin#%d" % i, text
        yield "a_raw_nel_reads_as_its_lf_twin.twin#%d" % i, lf_twin(text)
    for label, text in _templates(
        "the_ordinary_readers_read_a_raw_ls_or_ps", LINE_BREAK_TEMPLATES
    ):
        yield label, text
    for i, escape in enumerate(["\\N", "\\L", "\\P"]):
        yield (
            "an_escape_is_two_ascii_characters_and_stays_data#%d" % i,
            'k: "a%sb"\n' % escape,
        )
    for i, text in enumerate([
        "a: 1%sb: 2\n" % NEL,
        "a: [1,%s  2]\n" % NEL,
        "# c%sd: 1\n" % NEL,
        "k: |\n  a%s  b\n" % NEL,
    ]):
        yield "a_raw_nel_between_pairs_and_in_flow_gaps#%d" % i, text
    yield "the_limits_and_the_bytes_read_are_those_of_the_original#0", "k: a%s  b\n" % NEL


# ---------------------------------------------------------------------------------------------
# budget_tests.rs

def _budget_documents():
    yield "the_source_limit_counts_a_leading_bom#0", "%sa: 1\n" % BOM

    for i, text in enumerate(["", "# only a comment\n"]):
        yield "the_read_pipeline_builds_its_value_with_the_budgeted_decoder#%d" % i, text

    big = "a: &x [%s]\nl:\n%s" % ("1," * 3500, "  - *x\n" * 60)
    for i, doc in enumerate([
        big,
        "%TAG !e! tag:x:\n---\na: 1\n",
        "a: &x.y 1\n",
        "a: !t 1\n",
        "%s%sa: 1\n" % (BOM, BOM),
        "%sa: 1\r\nb: [x]\r\n" % BOM,
    ]):
        yield "the_strict_reader_names_the_rule_it_refused_under#%d" % i, doc

    for i, doc in enumerate([
        "k: '\"\\\"\\\"\\\"\\%sx'\n" % LS,
        "k: |\n  \"\\\"\\\"\\\"\\%s  x\n" % LS,
    ]):
        yield "original_source_limit_is_separate_from_growing_correction_scratch#%d" % i, doc
        yield (
            "original_source_limit_is_separate_from_growing_correction_scratch.over#%d" % i,
            doc + " ",
        )

    for i, doc in enumerate(["k: abcd\n", "!foo bar"]):
        yield "scalar_and_tag_refusals_explain_the_shared_and_strict_migration#%d" % i, doc


# ---------------------------------------------------------------------------------------------
# definition_yaml.rs mod tests

DOCUMENT_END_INPUTS = [
    "...\n",
    "# c\n...\n# d\n",
    "...\n...\n",
    "... # c\n",
    "...\n\n\n",
    "...\n---\n",
    "%s...\n" % BOM,
    "...\nk: v\n",
    "...\n---\nk: v\n",
    "...\nhello\n",
    "...\n...\n---\nk: v\n",
    "%s...\n---\nk: v\n" % BOM,
    "# c\n...\n--- {k: v}\n",
    "...",
    "...\t# c\n",
    "...\r\n",
    "...%s" % NEL,
]

INVALID_LEGACY_INPUTS = [
    "\t{}\n",
    "\tproject: {name: p}\n",
    "\u000b{}\n",
    "\u001b{}\n",
    "%s\t{}\n" % BOM,
]

SIGNED_REPEAT_DOCS = [
    "a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n",
    "a: &x 1\nb: &x 2\n",
    "&x a: 1\nb: &x 2\n",
    "a: &x [1]\nb: &x {c: 1}\n",
    "a: &x\nb: &x\n",
    "a: !!str &x 1\nb: &x !!str 2\n",
]


def _definition_yaml_documents():
    for i, text in enumerate(DOCUMENT_END_INPUTS):
        yield "document_end_before_first_document_is_syntax#%d" % i, text
    for i, text in enumerate(INVALID_LEGACY_INPUTS):
        yield "invalid_legacy_syntax_cannot_become_a_default_config#%d" % i, text
    yield (
        "yaml_bytes_resolve_merge_keys_without_reading_a_file#0",
        "defaults: &d {a: 1}\nchild: {<<: *d, b: 2}\n",
    )
    yield (
        "yaml_bytes_reject_oversized_input_before_parsing#0",
        b"x" * (MAX_YAML_READ_SIZE + 1),
    )
    yield "yaml_bytes_reject_invalid_utf8_with_the_source_name#0", b"\xff"
    yield (
        "yaml_bytes_enforce_the_alias_cap#0",
        "a: &a 1\nlist:\n%s" % ("  - *a\n" * (MAX_YAML_ALIASES + 1)),
    )
    yield (
        "yaml_bytes_enforce_the_expanded_node_budget#0",
        "a: &a [%s]\nlist:\n%s" % (",".join(["1"] * 3500), "  - *a\n" * 60),
    )
    for i, doc in enumerate(SIGNED_REPEAT_DOCS):
        yield "the_signed_repeat_is_refused_before_the_decoder_builds_a_value#%d" % i, doc
    yield (
        "the_repeat_is_refused_ahead_of_the_budgets_that_come_after_it#0",
        "a: &x 1\nb: &x 2\nl: [%s]\n" % ",".join(["*x"] * (MAX_YAML_ALIASES + 1)),
    )
    yield (
        "unique_anchors_aliases_and_merges_are_preserved#0",
        "base: &b {a: 1, b: 2}\nextra: &e {z: 9}\nchild: {<<: [*b, *e], b: 3}\n"
        "list: [&one 1, &two 2, *one, *two]\nk: &s 'it''s'\ncopy: *s\n",
    )
    yield (
        "unique_anchors_aliases_and_merges_are_preserved#1",
        "a: &x 1\nb: &X 2\nc: &x1 3\nd: [*x, *X, *x1]\n",
    )
    yield (
        "anchor_looking_text_is_not_a_definition#0",
        "a: has &x inside\nb: \"&x\"\nc: '&x'\nd: |\n  &x\n  &x\ne: >-\n  &x\n"
        "f: 1 # &x\n# &x\ng: !<t:&x> v\nh: &x ok\ni: *x\n",
    )
    yield "the_definition_reader_refuses_a_repeat_and_says_why#0", "a: &x 1\nb: &x 2\n"
    yield (
        "the_definition_reader_refuses_a_repeat_and_says_why#1",
        "a: &x 1\nb: *x\nc: &y 2\n",
    )
    yield (
        "no_unique_anchor_document_is_refused_for_having_many_anchors#0",
        "".join("- &a%d v\n" % n for n in range(60_000)),
    )


def generate():
    sources = [
        _generated_documents(),
        _templates("a_raw_ls_or_ps_in_a_quoted_value", QUOTED_VALUE_TEMPLATES),
        _templates("a_raw_ls_or_ps_in_a_block_value", BLOCK_VALUE_TEMPLATES),
        _templates("a_block_header_is_not_a_pipe_or_an_angle_bracket", BLOCK_HEADER_TEMPLATES),
        _templates("a_raw_ls_or_ps_that_cannot_be_proven_is_refused_by_name", REFUSED_TEMPLATES),
        _line_separator_singletons(),
        _elision_documents(),
        _line_break_documents(),
        _budget_documents(),
        _definition_yaml_documents(),
    ]
    for source in sources:
        for label, doc in source:
            yield label, doc if isinstance(doc, bytes) else doc.encode("utf-8")
