"""E47 line-break documents: raw NEL (U+0085), LS (U+2028) and PS (U+2029) in YAML source.

Port of the Rust tests below. Each source file is public and cited by git blob id in `../rust_source_pins.tsv`
(rows `e47`: path, blob, a public commit that carries it, the items ported). The blobs are on `main` or on an
open draft PR. A port is correct only if its documents hash to the identities the readers saw (README.md), not
because it matches the Rust text.

  crates/orch-infra/tests/e47_line_breaks.rs
    fn matrix() / fn fixtures()                     -> labels "nel_matrix#<name>", "ls_ps_matrix#<name>"
    a_raw_nel_reads_as_the_lf_it_is_to_the_1_0_reader_on_every_path  (text and its LF twin)
    the_importer_refuses_a_raw_ls_or_ps_wherever_it_stands           (text only)
    an_escaped_break_is_data_and_imports_as_1_0_reads_it             -> "escaped_break#<escape>"
    struct Rng / const SOUP / fn shaped() /
    generated_documents_with_a_nel_read_as_their_lf_twin_in_the_1_0_reader_and_every_path
                                                    -> "generated_nel_documents#<round>[.twin]"
  crates/orch-infra/tests/e47_import_shapes.rs
    fn task_yaml() and the five preflight tests     -> "import_shapes.<test>#<index>"
  crates/orch-core/src/definition_yaml/line_breaks.rs
    fn canonical_line_breaks()                      (the "LF twin" rewrite each test compares against)

The task files of `files_the_writer_made_read_back_whole_or_are_refused_by_the_importer` come out of
the repository's own YAML writer, ported for the E48 corpus: `_e48_writer.write_yaml_task`.
"""

import _e48_writer

NEL = "\u0085"
LS = "\u2028"
PS = "\u2029"
BREAKS = (("NEL", NEL), ("LS", LS), ("PS", PS))


def canonical_line_breaks(text):
    """orch_core::definition_yaml::canonical_line_breaks: NEL and a lone CR become LF, CRLF stays."""
    if NEL not in text:
        return text
    out = []
    last = len(text) - 1
    for i, c in enumerate(text):
        if c == NEL:
            out.append("\n")
        elif c == "\r" and (i == last or text[i + 1] != "\n"):
            out.append("\n")
        else:
            out.append(c)
    return "".join(out)


def _matrix():
    """e47_line_breaks.rs fn matrix(): (name, template) with `{B}` where the break stands."""
    t = []

    def add(name, text):
        t.append((name, text))

    for q, style in (("'", "single"), ('"', "double")):
        add(f"{style}.value.middle", f"k: {q}a{{B}}b{q}\n")
        add(f"{style}.value.start", f"k: {q}{{B}}ab{q}\n")
        add(f"{style}.value.end", f"k: {q}ab{{B}}{q}\n")
        add(f"{style}.value.alone", f"k: {q}{{B}}{q}\n")
        add(f"{style}.value.blank_after", f"k: {q}a{{B}} b{q}\n")
        add(f"{style}.value.blank_before", f"k: {q}a {{B}}b{q}\n")
        add(f"{style}.value.line_start", f"k: {q}a\n  {{B}}b{q}\n")
        add(f"{style}.value.line_end", f"k: {q}a{{B}}\n  b{q}\n")
        add(f"{style}.value.own_line", f"k: {q}a\n  {{B}}\n  b{q}\n")
        add(f"{style}.value.own_line_col0", f"k: {q}a\n{{B}}\n  b{q}\n")
        add(f"{style}.value.in_sequence", f"- {q}a{{B}}b{q}\n")
        add(f"{style}.value.in_flow", f"k: [{q}a{{B}}b{q}, c]\n")
        add(f"{style}.key.middle", f"{q}a{{B}}b{q}: v\n")
        add(f"{style}.key.start", f"{q}{{B}}ab{q}: v\n")
        add(f"{style}.key.end", f"{q}ab{{B}}{q}: v\n")
        add(f"{style}.key.blank_after", f"{q}a{{B}} b{q}: v\n")
        add(f"{style}.key.explicit_multiline", f"? {q}a{{B}}\n  b{q}\n: v\n")
        add(f"{style}.key.in_flow", f"{{{q}a{{B}}b{q}: 1}}\n")
    add("plain.value.middle", "k: a{B}b\n")
    add("plain.value.start", "k: {B}ab\n")
    add("plain.value.end", "k: ab{B}\n")
    add("plain.value.alone", "k: {B}\n")
    add("plain.value.blank_after", "k: a{B} b\n")
    add("plain.value.blank_before", "k: a {B}b\n")
    add("plain.value.line_start", "k: a\n  {B}b\n")
    add("plain.value.line_end", "k: a{B}\n  b\n")
    add("plain.value.own_line", "k: a\n  {B}\n  b\n")
    add("plain.value.own_line_col0", "k: a\n{B}\n  b\n")
    add("plain.value.in_sequence", "- a{B}b\n")
    add("plain.value.in_flow", "k: [a{B}b, c]\n")
    add("plain.value.number", "k: 1{B}2\n")
    add("plain.key.middle", "a{B}b: v\n")
    add("plain.key.start", "{B}ab: v\n")
    add("plain.key.end", "ab{B}: v\n")
    add("plain.key.blank_after", "a{B} b: v\n")
    add("plain.key.explicit_multiline", "? a{B}\n  b\n: v\n")
    add("plain.key.in_flow", "{a{B}b: 1}\n")
    for c, style in (("|", "literal"), (">", "folded")):
        add(f"{style}.value.middle", f"k: {c}\n  a{{B}}b\n")
        add(f"{style}.value.start", f"k: {c}\n  {{B}}ab\n")
        add(f"{style}.value.end", f"k: {c}\n  ab{{B}}\n")
        add(f"{style}.value.own_line", f"k: {c}\n  a\n  {{B}}\n  b\n")
        add(f"{style}.value.line_start_col0", f"k: {c}\n  a\n{{B}}  b\n")
        add(f"{style}.value.blank_after", f"k: {c}\n  a{{B}} b\n")
        add(f"{style}.value.blank_before", f"k: {c}\n  a {{B}}b\n")
        add(f"{style}.value.more_indented", f"k: {c}\n  a\n   {{B}}b\n")
        add(f"{style}.value.keep", f"k: {c}+\n  a{{B}}\n\n")
        add(f"{style}.value.strip", f"k: {c}-\n  a{{B}}\n")
        add(f"{style}.value.first_line", f"k: {c}\n{{B}}  a\n")
        add(f"{style}.value.after_header", f"k: {c}{{B}}  a\n")
        add(f"{style}.value.header_comment", f"k: {c} # c{{B}}  a\n")
        add(f"{style}.value.in_sequence", f"- {c}\n  a{{B}}b\n")
        add(f"{style}.key.middle", f"? {c}\n  a{{B}}b\n: v\n")
        add(f"{style}.key.start", f"? {c}\n  {{B}}ab\n: v\n")
        add(f"{style}.key.end", f"? {c}\n  ab{{B}}\n: v\n")
    add("structure.after_colon", "k:{B}v\n")
    add("structure.between_pairs", "a: 1{B}b: 2\n")
    add("structure.after_value", "a: 1 {B}\nb: 2\n")
    add("structure.comment_end", "a: 1 # c{B}b: 2\n")
    add("structure.comment_start", "# c{B}d\na: 1\n")
    add("structure.leading", "{B}a: 1\n")
    add("structure.blank_line", "a: 1\n{B}\nb: 2\n")
    add("structure.trailing", "a: 1\n{B}")
    add("structure.after_document_start", "---{B}a: 1\n")
    add("structure.directive", "%YAML 1.1{B}---\na: 1\n")
    add("structure.indent", "a:\n  b: 1{B}  c: 2\n")
    add("structure.in_flow_sequence", "a: [1,{B}2]\n")
    add("structure.in_flow_mapping", "a: {b: 1,{B}c: 2}\n")
    add("structure.anchor", "a: &x{B}1\nb: *x\n")
    add("structure.tag", "a: !!str{B}1\n")
    add("structure.after_dash", "-{B}a\n")
    add("structure.nested_sequence", "- - a{B}  - b\n")
    add("structure.escaped_line_break", 'k: "a\\{B}  b"\n')
    add("structure.merge_key", "a: &x\n  p: 1{B}  q: 2\nb:\n  <<: *x\n")
    add("neighbour.cr_before", "k: 'a\r{B}b'\n")
    add("neighbour.crlf_before", "k: 'a\r\n{B}b'\n")
    add("neighbour.lf_after", "k: 'a{B}\nb'\n")
    add("neighbour.crlf_after", "k: 'a{B}\r\nb'\n")
    add("neighbour.two", "k: 'a{B}{B}b'\n")
    add("neighbour.cr_run", "k: 'a\r\r{B}b'\n")
    return t


def _matrix_documents():
    """fn fixtures(): every template x every break. A NEL fixture is read beside its LF twin."""
    for name, template in _matrix():
        for label, b in BREAKS:
            text = template.replace("{B}", b)
            if label == "NEL":
                yield f"nel_matrix#{name}.NEL", text
                yield f"nel_matrix#{name}.NEL.twin", canonical_line_breaks(text)
            else:
                yield f"ls_ps_matrix#{name}.{label}", text
    for escape in ("\\N", "\\L", "\\P"):
        yield f"escaped_break#{escape}", 'k: "a%sb"\n' % escape


_MASK = 0xFFFFFFFFFFFFFFFF


class _Rng:
    """e47_line_breaks.rs struct Rng: xorshift64 over wrapping u64."""

    def __init__(self, seed):
        self.state = seed

    def next(self):
        s = self.state
        s ^= (s << 13) & _MASK
        s ^= s >> 7
        s ^= (s << 17) & _MASK
        self.state = s
        return s

    def below(self, n):
        return self.next() % n

    def pick(self, of):
        return of[self.below(len(of))]


SOUP = (
    "a", "b", "1", " ", "  ", "\t", "\n", "\n", "\r", "\r\n", NEL, NEL, NEL, ":", ": ", "- ",
    "? ", "'", '"', "\\", "|", ">", "|-", ">+", "#", " #", "&x", "*x", "!!str ", "---", "...",
    "%YAML 1.1", "%TAG", "[", "]", "{", "}", ",", "~", "true", "<<", "\\N", "k: ", "\n  ",
)

_PIECES = ("a", "b c", " ", "\n  ", "\n", "\r\n", NEL, NEL, "x:", "#", "-")


def _shaped(rng):
    """fn shaped(): a few entries, each a key and a value in a random style."""
    out = []
    for _ in range(1 + rng.below(3)):
        style = rng.below(3)
        if style == 0:
            out.append("k")
        elif style == 1:
            out.append("'%s'" % rng.pick(_PIECES))
        else:
            out.append('"%s"' % rng.pick(_PIECES))
        out.append(rng.pick((": ", ":", ": ", ":\n  ")))
        body = "".join(rng.pick(_PIECES) for _ in range(1 + rng.below(4)))
        style = rng.below(6)
        if style == 0:
            out.append("'%s'" % body)
        elif style == 1:
            out.append('"%s"' % body)
        elif style == 2:
            out.append(body)
        elif style == 3:
            out.append("|\n  %s" % body)
        elif style == 4:
            out.append(">-\n  %s" % body)
        else:
            out.append("[%s, c]" % body)
        out.append(rng.pick(("\n", "\n", NEL, "\r\n", " # c\n")))
    return "".join(out)


def _generated_documents():
    """generated_documents_with_a_nel_read_as_their_lf_twin...: 6,000 rounds, NEL ones kept."""
    rng = _Rng(0x9E3779B97F4A7C15)
    for round_index in range(6000):
        if round_index % 2 == 0:
            text = "".join(SOUP[rng.below(len(SOUP))] for _ in range(3 + rng.below(14)))
        else:
            text = _shaped(rng)
        if NEL not in text:
            continue
        yield f"generated_nel_documents#{round_index}", text
        yield f"generated_nel_documents#{round_index}.twin", canonical_line_breaks(text)


def task_yaml(title):
    """e47_import_shapes.rs fn task_yaml(): a task file whose title is the YAML under test."""
    return (
        "id: tsk_a\ntitle: %s\ndescription: d\nstatus: todo\npriority: 2\n"
        "created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n"
        "attempts: 0\nmax_attempts: 3\n" % title
    )


def _nel_byte_ceiling_document():
    """the_byte_limit_counts_the_original_bytes_of_a_nel_document: a comment of NELs, 1 MiB exactly.

    Only the at-ceiling document is a corpus member: the one byte over it is refused on size, so no
    reader ever sees it.
    """
    ceiling = 1_048_576
    head = task_yaml("t") + "#"
    nels = (ceiling - len(head)) // 2
    text = head + NEL * nels
    return text + "x" * (ceiling - (len(head) + 2 * nels))


def _import_shape_documents():
    """The five preflight tests of e47_import_shapes.rs, in source order."""
    for b, label in ((LS, "LS"), (PS, "PS")):
        texts = [
            task_yaml("'a%sb'" % b),
            task_yaml('"a%sb"' % b),
            task_yaml("a%sb" % b),
            task_yaml("|-\n  a%sb" % b),
            "# c%sd\n%s" % (b, task_yaml("t")),
            "%s# c%s\n" % (task_yaml("t"), b),
            "%%YAML 1.1%s---\n%s" % (b, task_yaml("t")),
        ]
        for i, text in enumerate(texts):
            yield f"import_shapes.ls_or_ps_refused#{label}.{i}", text

    for i, text in enumerate([
        "k: 'private-marker%smore'\n" % LS,
        "%sz: |\n  \n" % task_yaml("private-marker"),
        task_yaml("{'private-marker\nmore': 1}"),
        "%sz: |\n  private-marker" % task_yaml("t"),
    ]):
        yield f"import_shapes.refusal_echoes_nothing#{i}", text

    templates = ["'a{B}b'", '"a{B}b"', "a{B}b", "'a{B}  b'", "|-\n  a{B}b", ">-\n  a{B}b\n"]
    for i, template in enumerate(templates):
        yield f"import_shapes.nel_read_as_lf#{i}", task_yaml(template.replace("{B}", NEL))
        yield f"import_shapes.nel_read_as_lf#{i}.lf", task_yaml(template.replace("{B}", "\n"))
    yield "import_shapes.nel_read_as_lf#whole", task_yaml("'a%s  b'" % NEL)
    yield "import_shapes.nel_read_as_lf#two", task_yaml("a%s%s" % (NEL, NEL))

    for escape in ("\\N", "\\L", "\\P"):
        yield f"import_shapes.escape_is_data#{escape}", task_yaml('"a%sb"' % escape)

    for i, text in enumerate([
        "%sz: |\n  \n" % task_yaml("t"),
        "%sz: |\n" % task_yaml("t"),
        "%sz: >+\n\n  \n" % task_yaml("t"),
        "%sz: |\n  text" % task_yaml("t"),
        task_yaml("{'a\n b': 1}"),
        task_yaml("{'a'\n : 1}"),
        task_yaml("{%s: 1}" % ("a" * 1025)),
        task_yaml("|\n  a\n"),
        task_yaml("|-\n"),
        "%sz: |-\n  text" % task_yaml("t"),
        task_yaml("{%s: 1}" % ("a" * 1024)),
        task_yaml("{? 'a\n b' : 1}"),
        task_yaml("{'a': 1, b: 2}"),
    ]):
        yield f"import_shapes.reader_disagreements#{i}", text

    yield "import_shapes.byte_ceiling#at", _nel_byte_ceiling_document()


_WRITER_SHAPES = (
    "alpha{B}beta",
    "{B}alpha",
    "alpha{B}",
    "{B}",
    "alpha {B}beta",
    "alpha{B} beta",
    "alpha\n{B}beta",
    "alpha{B}\nbeta",
    "alpha\nbeta{B}gamma",
    "alpha{B}{B}beta",
    "- alpha{B}beta: gamma",
)


def _written_documents():
    """files_the_writer_made_read_back_whole_or_are_refused_by_the_importer.

    `task_with(&text, &text)` puts the same characters in a block scalar (the description) and in a
    single-line scalar (the title), and the file the writer leaves is read back whole.
    """
    for label, b in BREAKS:
        for index, shape in enumerate(_WRITER_SHAPES):
            text = shape.replace("{B}", b)
            yield f"writer_shapes#{label}.{index}", _e48_writer.write_yaml_task(
                title=text, description=text
            )


def generate():
    for part in (_generated_documents(), _matrix_documents(), _import_shape_documents()):
        for label, text in part:
            yield label, text.encode()
    yield from _written_documents()
