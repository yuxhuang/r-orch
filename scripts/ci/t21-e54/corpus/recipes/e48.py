"""E48: the documents crates/orch-infra/tests/e48_line_separators.rs reads.

Ported from that file, function for function. It is public, cited by git blob id in `../rust_source_pins.tsv`
(rows `e48`; on an open draft PR). That blob differs from the version this port was first read from in two
test bodies only (`each_readers_scalar_scratch_is_charged_tight_for_both_scanners` and
`each_readers_terms_hold_the_capacities_allocated_and_end_with_their_lifetimes`: assertions about the memory
ledger, which hand no document to a reader), so no generator function differs. A port is correct only if its
documents hash to the identities the readers saw (README.md), not because it matches the Rust text.

  matrix()                                       -> matrix()            "corpus#<name>.<break>"
  extras()                                       -> extras()            "corpus#<name>.<break>"
  writer_shapes() + task_with() + write_yaml()   -> writer_shapes()     "corpus#writer.<shape>.<break>"
  cases()                                        -> cases()
  header_documents()                             -> header_documents()  "header#<index>.<break>"
    and the LF twin `a_block_header_is_the_indicator_that_opens_the_scalar_and_never_one_in_a_key`
    reads in its `ordinary` arm                                         "header_lf#<index>"
  Rng + soak_documents()                         -> Rng + soak_documents()  "soak#<index>"
  accounting_documents()                         -> accounting_documents()  "accounting#<index>"
  scratch_documents()                            -> scratch_documents()     "scratch#<name>"
  the_reported_documents_keep_their_whole_mapping -> reported_documents()    "reported#<key>.<break>"
  the_allowance_comes_from_the_text_read_and_not_from_the_readers_ceiling   "allowance#0"

Every document is the bytes the test hands a reader: `case.text.as_bytes()` for a template,
the file's own bytes for a writer shape (`_e48_writer.write_yaml_task`). The tests that only
re-read the same corpus — `the_corpus_is_the_179_templates_with_four_breaks`,
`a_raw_ls_or_ps_...`, `ls_and_ps_read_alike...`, `the_nel_and_lf_controls_...`,
`column_zero_quoted_continuations_...`, `corrected_documents_...`, `assert_reads`,
`the_writer_shapes_...` and `the_importer_refuses_every_raw_ls_and_ps_...` — add no bytes of
their own.
"""

import _e48_writer

NEL = '\u0085'
LS = '\u2028'
PS = '\u2029'
LF = '\n'

BREAKS = (('NEL', NEL), ('LS', LS), ('PS', PS), ('LF', LF))


def esc(s):
    """fn esc(): the escaping the writer case names are built with."""
    out = []
    for c in s:
        o = ord(c)
        if c == '\n':
            out.append('\\n')
        elif c == '\r':
            out.append('\\r')
        elif c == '\t':
            out.append('\\t')
        elif c == '\\':
            out.append('\\\\')
        elif o < 0x20 or 0x7F <= o < 0x100 or c in (LS, PS):
            out.append('\\u{%x}' % o)
        else:
            out.append(c)
    return ''.join(out)


def matrix():
    """fn matrix(): the 114 cases of the measurement. `{B}` is where the break stands."""
    t = []
    for q, style in (("'", 'single'), ('"', 'double')):
        t += [
            (f'{style}.value.middle', f'k: {q}a{{B}}b{q}\n'),
            (f'{style}.value.start', f'k: {q}{{B}}ab{q}\n'),
            (f'{style}.value.end', f'k: {q}ab{{B}}{q}\n'),
            (f'{style}.value.alone', f'k: {q}{{B}}{q}\n'),
            (f'{style}.value.blank_after', f'k: {q}a{{B}} b{q}\n'),
            (f'{style}.value.blank_before', f'k: {q}a {{B}}b{q}\n'),
            (f'{style}.value.line_start', f'k: {q}a\n  {{B}}b{q}\n'),
            (f'{style}.value.line_end', f'k: {q}a{{B}}\n  b{q}\n'),
            (f'{style}.value.own_line', f'k: {q}a\n  {{B}}\n  b{q}\n'),
            (f'{style}.value.own_line_col0', f'k: {q}a\n{{B}}\n  b{q}\n'),
            (f'{style}.value.in_sequence', f'- {q}a{{B}}b{q}\n'),
            (f'{style}.value.in_flow', f'k: [{q}a{{B}}b{q}, c]\n'),
            (f'{style}.key.middle', f'{q}a{{B}}b{q}: v\n'),
            (f'{style}.key.start', f'{q}{{B}}ab{q}: v\n'),
            (f'{style}.key.end', f'{q}ab{{B}}{q}: v\n'),
            (f'{style}.key.blank_after', f'{q}a{{B}} b{q}: v\n'),
            (f'{style}.key.explicit_multiline', f'? {q}a{{B}}\n  b{q}\n: v\n'),
            (f'{style}.key.in_flow', '{%sa{B}b%s: 1}\n' % (q, q)),
        ]
    t += [
        ('plain.value.middle', 'k: a{B}b\n'),
        ('plain.value.start', 'k: {B}ab\n'),
        ('plain.value.end', 'k: ab{B}\n'),
        ('plain.value.alone', 'k: {B}\n'),
        ('plain.value.blank_after', 'k: a{B} b\n'),
        ('plain.value.blank_before', 'k: a {B}b\n'),
        ('plain.value.line_start', 'k: a\n  {B}b\n'),
        ('plain.value.line_end', 'k: a{B}\n  b\n'),
        ('plain.value.own_line', 'k: a\n  {B}\n  b\n'),
        ('plain.value.own_line_col0', 'k: a\n{B}\n  b\n'),
        ('plain.value.in_sequence', '- a{B}b\n'),
        ('plain.value.in_flow', 'k: [a{B}b, c]\n'),
        ('plain.value.number', 'k: 1{B}2\n'),
        ('plain.key.middle', 'a{B}b: v\n'),
        ('plain.key.start', '{B}ab: v\n'),
        ('plain.key.end', 'ab{B}: v\n'),
        ('plain.key.blank_after', 'a{B} b: v\n'),
        ('plain.key.explicit_multiline', '? a{B}\n  b\n: v\n'),
        ('plain.key.in_flow', '{a{B}b: 1}\n'),
    ]
    for c, style in (('|', 'literal'), ('>', 'folded')):
        t += [
            (f'{style}.value.middle', f'k: {c}\n  a{{B}}b\n'),
            (f'{style}.value.start', f'k: {c}\n  {{B}}ab\n'),
            (f'{style}.value.end', f'k: {c}\n  ab{{B}}\n'),
            (f'{style}.value.own_line', f'k: {c}\n  a\n  {{B}}\n  b\n'),
            (f'{style}.value.line_start_col0', f'k: {c}\n  a\n{{B}}  b\n'),
            (f'{style}.value.blank_after', f'k: {c}\n  a{{B}} b\n'),
            (f'{style}.value.blank_before', f'k: {c}\n  a {{B}}b\n'),
            (f'{style}.value.more_indented', f'k: {c}\n  a\n   {{B}}b\n'),
            (f'{style}.value.keep', f'k: {c}+\n  a{{B}}\n\n'),
            (f'{style}.value.strip', f'k: {c}-\n  a{{B}}\n'),
            (f'{style}.value.first_line', f'k: {c}\n{{B}}  a\n'),
            (f'{style}.value.after_header', f'k: {c}{{B}}  a\n'),
            (f'{style}.value.header_comment', f'k: {c} # c{{B}}  a\n'),
            (f'{style}.value.in_sequence', f'- {c}\n  a{{B}}b\n'),
            (f'{style}.key.middle', f'? {c}\n  a{{B}}b\n: v\n'),
            (f'{style}.key.start', f'? {c}\n  {{B}}ab\n: v\n'),
            (f'{style}.key.end', f'? {c}\n  ab{{B}}\n: v\n'),
        ]
    # Where no scalar is: structure, comments, directives, properties.
    t += [
        ('structure.after_colon', 'k:{B}v\n'),
        ('structure.between_pairs', 'a: 1{B}b: 2\n'),
        ('structure.after_value', 'a: 1 {B}\nb: 2\n'),
        ('structure.comment_end', 'a: 1 # c{B}b: 2\n'),
        ('structure.comment_start', '# c{B}d\na: 1\n'),
        ('structure.leading', '{B}a: 1\n'),
        ('structure.blank_line', 'a: 1\n{B}\nb: 2\n'),
        ('structure.trailing', 'a: 1\n{B}'),
        ('structure.after_document_start', '---{B}a: 1\n'),
        ('structure.directive', '%YAML 1.1{B}---\na: 1\n'),
        ('structure.indent', 'a:\n  b: 1{B}  c: 2\n'),
        ('structure.in_flow_sequence', 'a: [1,{B}2]\n'),
        ('structure.in_flow_mapping', 'a: {b: 1,{B}c: 2}\n'),
        ('structure.anchor', 'a: &x{B}1\nb: *x\n'),
        ('structure.tag', 'a: !!str{B}1\n'),
        ('structure.after_dash', '-{B}a\n'),
        ('structure.nested_sequence', '- - a{B}  - b\n'),
        ('structure.escaped_line_break', 'k: "a\\{B}  b"\n'),
        ('structure.merge_key', 'a: &x\n  p: 1{B}  q: 2\nb:\n  <<: *x\n'),
        # Line-break neighbours: a CR before a NEL is a break of its own, and CRLF stays one.
        ('neighbour.cr_before', "k: 'a\r{B}b'\n"),
        ('neighbour.crlf_before', "k: 'a\r\n{B}b'\n"),
        ('neighbour.lf_after', "k: 'a{B}\nb'\n"),
        ('neighbour.crlf_after', "k: 'a{B}\r\nb'\n"),
        ('neighbour.two', "k: 'a{B}{B}b'\n"),
        ('neighbour.cr_run', "k: 'a\r\r{B}b'\n"),
    ]
    assert len(t) == 114
    return t


def extras():
    """fn extras(): the 46 further templates."""
    t = [
        # whitespace-only literals and folded, with the break as content or as a line end
        ('ws.literal.only', 'k: |\n  {B}\n'),
        ('ws.literal.blank_then_break', 'k: |\n  {B}\n  \n'),
        ('ws.literal.keep_only', 'k: |+\n  {B}\n'),
        ('ws.literal.strip_only', 'k: |-\n  {B}\n'),
        ('ws.literal.spaces_break', 'k: |\n   {B}  \n'),
        ('ws.folded.only', 'k: >\n  {B}\n'),
        ('ws.folded.keep_only', 'k: >+\n  {B}\n'),
        ('ws.folded.strip_only', 'k: >-\n  {B}\n'),
        ('ws.literal.empty_lines', 'k: |\n\n  {B}\n\n'),
        ('ws.literal.indicator', 'k: |2\n  {B}\n'),
        ('ws.double.blank_only', 'k: " {B} "\n'),
        ('ws.single.blank_only', "k: ' {B} '\n"),
        ('ws.plain_comment', 'k: # {B}\n  v\n'),
        # multiline flow keys (LF-level difference on every break)
        ('flowkey.single', "{'a{B}b': 1}\n"),
        ('flowkey.double', '{"a{B}b": 1}\n'),
        ('flowkey.plain', '{a{B}b: 1}\n'),
        ('flowkey.seq_of', "[{'a{B}b': 1}]\n"),
        ('flowkey.nested', "k: {x: {'a{B}b': 1}}\n"),
        ('flowkey.explicit', "{? 'a{B}b' : 1}\n"),
        # edges of the document
        ('edge.only_break', '{B}'),
        ('edge.break_then_doc', '{B}k: v\n'),
        ('edge.doc_then_break', 'k: v{B}'),
        ('edge.bom_break', "\ufeffk: 'a{B}b'\n"),
        ('edge.bom_then_break', '\ufeff{B}k: v\n'),
        ('edge.doc_marker', '---{B}k: v\n'),
        ('edge.doc_end', 'k: v\n...{B}'),
        ('edge.comment_last', 'k: v # c{B}'),
        ('edge.empty_comment_line', '# {B}\nk: v\n'),
        ('edge.two_docs', 'k: v\n---{B}k2: v\n'),
        ('edge.directive_yaml', '%YAML 1.1{B}---\nk: v\n'),
        ('edge.directive_tag', '%TAG !e! tag:e,2000:{B}---\nk: v\n'),
        ('edge.crlf_around', "k: 'a\r\n{B}\r\nb'\n"),
        ('edge.cr_only_doc', 'k: v\r{B}j: w\r'),
        ('edge.tab_before', "k: 'a\t{B}b'\n"),
        ('edge.tab_after', "k: 'a{B}\tb'\n"),
        ('edge.nbsp', "k: 'a\u00a0{B}b'\n"),
        ('edge.double_escape_break', 'k: "a\\\\{B}b"\n'),
        ('edge.double_escape_n', 'k: "a\\n{B}b"\n'),
        ('edge.double_x85', 'k: "a\\x85{B}b"\n'),
        ('edge.double_u2028', 'k: "a\\u2028{B}b"\n'),
        ('edge.plain_url', 'k: http://x/{B}y\n'),
        ('edge.plain_hash', 'k: a #{B}b\n'),
        ('edge.seq_in_map', 'k:\n- a{B}b\n- c\n'),
        ('edge.deep', "a:\n  b:\n    c: 'x{B}y'\n"),
        ('edge.value_after_key_break', 'k:{B}  v\n'),
        ('edge.quoted_key_value', "'a{B}b': 'c{B}d'\n"),
    ]
    assert len(t) == 46
    return t


def writer_shapes():
    """fn writer_shapes(): the 19 texts the repository's own `write_yaml` is given."""
    t = [
        'alpha{B}beta',
        '{B}alpha',
        'alpha{B}',
        '{B}',
        'alpha {B}beta',
        'alpha{B} beta',
        'alpha\n{B}beta',
        'alpha{B}\nbeta',
        'alpha\nbeta{B}gamma',
        'alpha{B}{B}beta',
        '- alpha{B}beta: gamma',
        '  {B}  ',
        'a{B}b\nc{B}d\n',
        '{B}\n{B}',
        "'q{B}'",
        '"d{B}"',
        'x: {B}',
        'a #{B}b',
        'multi\n\n{B}\n\nline',
    ]
    assert len(t) == 19
    return t


def cases():
    """fn cases(): the 179 templates with every break, as (name, document-bytes).

    A writer case is the file `write_yaml` left behind, read back whole: the same text is
    given as the title and as the description, so the writer makes both a single-line form
    and a block of it.
    """
    out = []
    for name, template in matrix() + extras():
        for label, b in BREAKS:
            out.append((f'{name}.{label}', template.replace('{B}', b).encode()))
    for shape in writer_shapes():
        for label, b in BREAKS:
            text = shape.replace('{B}', b)
            out.append((
                f'writer.{esc(shape)}.{label}',
                _e48_writer.write_yaml_task(title=text, description=text),
            ))
    assert len(out) == 179 * 4
    return out


# ---------------------------------------------------------------------------------------
# Block scalar headers beside indicator-like key text.

def _header_shapes():
    """fn header_documents(), with the key, tail and properties each template was built
    from, so that the templates whose LF twin the test also reads can be told apart."""
    shapes = []
    for ind in ('|', '>'):
        keys = [
            f'report{ind}#id',
            f'report{ind}',
            f'a{ind}b',
            f'"a {ind}#b"',
            f'"a {ind} # b {ind}"',
            f'"{ind}"',
            f'"x{ind}"',
            f'"a {ind}"',
            f"'a {ind}#b'",
            f"'a {ind} # {ind}'",
            'report',
        ]
        tails = [
            f'{ind}',
            f'{ind}-',
            f'{ind}+',
            f'{ind}2',
            f'{ind}2-',
            f'{ind} # c',
            f'{ind} # c {ind}',
            f'{ind}  # {ind}-',
            f'{ind}# c {ind}',
        ]
        props = ('', '&anc ', '!!str ', '&anc !!str ')
        for key in keys:
            for tail in tails:
                for prop in props:
                    shapes.append((
                        f'before: x\n{key}: {prop}{tail}\n  title{{B}}  detail\nafter: y\n',
                        prop,
                        tail,
                    ))
        # The four shapes below carry no properties and no tail of their own, so the empty
        # strings stand for both: none of them is read with an LF for the break.
        # The same shapes nested, in a sequence of mappings, with the block last and not last.
        shapes.append((
            f'items:\n  - "a {ind}#b": {ind} # c {ind}\n      one{{B}}      two\n    n: 1\n  - m: 2\n',
            '',
            '',
        ))
        shapes.append((
            f'items:\n  - first: 1\n    report{ind}#id: {ind}-\n      one{{B}}      two\n',
            '',
            '',
        ))
        # An alias for a key with the indicator in its text.
        shapes.append((
            f'before: x\nlist:\n  - &k "a {ind}#b"\n  - *k : {ind}\n      title{{B}}      detail\n  - z\n',
            '',
            '',
        ))
        # A block that follows its header after a comment line and a blank line.
        shapes.append((
            f'a: 1\n"p {ind}#q":\n  # {ind} {ind}\n\n  {ind}\n  title{{B}}  detail\nz: 2\n',
            '',
            '',
        ))
    return shapes


def header_documents():
    """The templates of `a_block_header_is_the_indicator_that_opens_the_scalar_and_never_one_in_a_key`."""
    return [template for template, _, _ in _header_shapes()]


def header_lf_twins():
    """The templates whose LF document that test reads as well.

    Its `ordinary` arm — a refusal the reader gives the same document with a plain line feed
    for the break — evaluates `read(reader, template.replace("{B}", "\\n"))` in its guard, so
    that document is read too. The arm is reached by the templates the strict and
    organization readers refuse for a reason of their own, which is the `!!str` tag, and only
    where the named refusal of the arm before it does not already apply: a tail that glues a
    comment to the header (`|# c |`) is refused by name, with the rule, by every reader. That
    leaves 352 templates, and 1,600 LS and PS documents plus those 352 is the 1,952 the
    capture holds for this test.
    """
    return [
        template
        for template, prop, tail in _header_shapes()
        if '!!str ' in prop and not tail.startswith(('|#', '>#'))
    ]


def reported_documents():
    """fn the_reported_documents_keep_their_whole_mapping: a pipe in the key, read whole."""
    out = []
    for b, label in ((LS, 'LS'), (PS, 'PS')):
        for key in ('report|#id', '"report |#id"', "'report |#id'"):
            out.append((f'{key}.{label}', f'{key}: |\n  title{b}  detail\nnext: 1\n'))
    return out


# ---------------------------------------------------------------------------------------
# The generated soak.

class Rng:
    """struct Rng: xorshift64 over wrapping u64 arithmetic."""

    MASK = 0xFFFFFFFFFFFFFFFF

    def __init__(self, seed):
        self.state = seed

    def next(self):
        s = self.state
        s ^= (s << 13) & self.MASK
        s ^= s >> 7
        s ^= (s << 17) & self.MASK
        self.state = s
        return s


def soak_documents(rounds=8):
    """fn soak_documents(): every template with each `{B}` an independent draw, `rounds`
    times over, from a fixed seed. `E48_SOAK` is unset in the capture, so `rounds` is 8."""
    breaks = (LS, PS, NEL, LF, '\r\n', '\r', LS, PS)
    rng = Rng(0x6D2B79F5A24C9E31)
    out = []
    for _, template in matrix() + extras():
        for _ in range(rounds):
            text = []
            for i, part in enumerate(template.split('{B}')):
                if i > 0:
                    text.append(breaks[rng.next() % len(breaks)])
                text.append(part)
            out.append(''.join(text))
    return out


def has_line_separator(text):
    """orch_core::definition_yaml::has_line_separator."""
    return LS in text or PS in text


# ---------------------------------------------------------------------------------------
# E26: the live-byte accounting documents.

def accounting_documents():
    """fn accounting_documents(): read by `each_reader_refuses_exactly_one_byte_over_either_of_its_allowances`
    and `each_readers_terms_hold_the_capacities_allocated_and_end_with_their_lifetimes`."""
    escapes = '"\\ ' * 300
    flow = 'x, ' * 100
    return [
        f"k: 'a{LS}b'\nj: 'x{NEL}  y'\nl:\n  - m: |\n      p{PS}      q\n",
        f"k: '{escapes}{LS}'\n",
        f'k: a{NEL}  b\nj: c\n',
        f'\ufeffk: "a{PS} b"\n',
        'k: v\nj: [1, 2]\n',
        f"k: [{flow}]\nj: 'a{LS}b'\n",
    ]


def scratch_documents():
    """fn scratch_documents(): read by `each_readers_scalar_scratch_is_charged_tight_for_both_scanners`."""
    return [
        ('quoted', "k: '%s%s'\nj: 1\n" % ('a  ' * 200, LS)),
        ('quoted escapes', 'k: "%s%s"\n' % ('\\L' * 200, LS)),
        ('quoted breaks', 'k: "a%s%s  b"\nj: 1\n' % (LS, '\n' * 200)),
        ('block', 'k: |\n  %s%s\n\n\n  tail\n' % ('t\t' * 200, LS)),
        ('block breaks', 'k: >+\n  a%s\n%s  b\nj: 1\n' % (PS, '\n' * 300)),
    ]


def allowance_document():
    """fn the_allowance_comes_from_the_text_read_and_not_from_the_readers_ceiling."""
    return f"k: 'a{LS}b'\n"


def generate():
    for name, doc in cases():
        yield f'corpus#{name}', doc

    for i, template in enumerate(header_documents()):
        for b, label in ((LS, 'LS'), (PS, 'PS')):
            yield f'header#{i}.{label}', template.replace('{B}', b).encode()
    for i, template in enumerate(header_lf_twins()):
        yield f'header_lf#{i}', template.replace('{B}', LF).encode()

    for i, text in enumerate(soak_documents()):
        # The soak reads a document only if a raw LS or PS stands in it.
        if has_line_separator(text):
            yield f'soak#{i}', text.encode()

    for i, text in enumerate(accounting_documents()):
        yield f'accounting#{i}', text.encode()
    for name, text in scratch_documents():
        yield f'scratch#{name}', text.encode()
    for name, text in reported_documents():
        yield f'reported#{name}', text.encode()
    yield 'allowance#0', allowance_document().encode()
