# Proposed YAML reader compatibility changes

Status: proposed for the constructing-decoder amendment; not shipped or qualified. Check the installed
version's behavior before using this as upgrade guidance. The [specification](../specs/2026-11-20-sqlite-storage.md#proposed-constructing-decoder-amendment-f-2)
contains the exact per-reader limits and counting rules.

The proposed shared config/entity, strict authored-definition/organization-template and importer readers
allow at most 1 MiB of UTF-8 source, 200,000 constructed nodes including mapping keys and expanded aliases,
64 source aliases and 4 MiB of expanded scalar text per parse call. Shared collection depth is at most
128; strict and importer depth is at most 64. Shared resolved/expanded tag text has a separate 4 MiB
allowance; strict and importer inputs still forbid explicit tags. Limits include their endpoints; bytes
are UTF-8 bytes, not characters, and 1 MiB means 1,048,576 bytes. These are payload ceilings, not RAM limits.

Anchor and alias names must be nonempty ASCII letters, digits, `_` or `-`, case-sensitive. A document may
define each name only once. Identity resets per document, without relaxing the reader's document-count
rule: the importer still requires exactly one document. Line-initial `%TAG` directives are refused,
including after an initial UTF-8 BOM, and an invalid anchor or alias name is refused the same way.
LF, CRLF, CR, NEL, LS and PS line breaks are covered. Refusal is event-coupled: each reader hands every
parser event to this check before using it or asking for the next event. The input is refused at the
first event that carries the directive or name, before any later event is read and before orch builds
a node, tag, alias or value for the document. The pinned YAML parser still scans up to and including
that event first, and that work counts against the reader's memory limit.
When the document also holds a raw LS or PS, the shared and organization readers still name an invalid
anchor or alias name (`anchor_name`), a repeated anchor, a `%TAG` directive (`directive`), an unknown `%`
directive and a byte-order mark that is not first in the source, with the same words as without it. Each is
named at the event that carries it, so a raw LS or PS the correction cannot read that comes after it
is not reported. One that comes before it is reported as `line_break` by the shared reader; the
organization reader, which checks the events before it reads the text, names the fault. The strict definition reader reports any such
refusal as `line_break` rather than naming the directive or name (issue 636); it is refused either way.
A text with a raw LS or PS that the correction cannot read, or whose source policy faults are not
named above (a control character, for example), is refused as `line_break`. Budget, tag, document-count and
shape errors keep their own rules and words.
One UTF-8 BOM at byte offset zero is skipped and counts toward the source-byte limit; a second
leading BOM is refused. Raw U+FEFF inside an otherwise accepted scalar is data, as described below.
All ordinary readers and the importer refuse a
column-zero `...` document-end marker before the first document, even when another document follows,
as orch 1.0 does, with the single BOM exception described below.
Text inside a quoted or block scalar is data rather than a directive or anchor definition.
Existing per-reader empty/null/default rules remain.

**R-DOCEND-B — new refusal:** a file containing only a leading BOM followed immediately by `...`,
optionally with trailing comments or blank lines, read as the string `"..."` in orch 1.0 and is refused
by the proposed readers. Every typed definition, organization, entity and remote caller already refused
that string in 1.0, and the importer already refused the file. The legacy file-backend `config.yml`
reader used defaults under 1.0; it now refuses the file with
`a document-end marker cannot come before the first document` (prefixed by the file path).
Global config still falls back to defaults, with an unreadable-config warning.
R-DOCEND-B is the single new refusal introduced by the leading document-end marker rule; the other
leading-marker refusals restore 1.0 behavior. The importer reports `unreadable`.

## Raw U+FEFF in scalar data

The signed intended behavior preserves orch 1.0/libyaml's decoded value for raw U+FEFF inside
otherwise accepted hand-edited scalars. This applies to single-quoted, double-quoted, plain,
literal (`|`) and folded (`>`) scalars, used as keys or values. Preserve the character at the
start, middle or end of scalar content, including on continuation lines. Apply the scalar's
ordinary folding and chomping rules; do not remove U+FEFF or treat it as a line break or blank.
A scalar can contain more than one such character and can follow a permitted leading stream BOM.

Key syntax still matters. Block scalar keys and multiline scalar keys use explicit `?` / `:`
key syntax. An implicit plain key starting with raw U+FEFF at column zero is refused by the
libyaml oracle; spelling an explicit key distinguishes that scalar position from a stream mark.
This compatibility requirement does not admit invalid YAML, relax the existing column-zero
continuation differences below, or permit another leading stream BOM. Any remaining placement
that 1.0 accepts and the amended reader refuses must be identified explicitly before qualification.

The importer retains its existing shape, document-count, tag, alias, depth and payload checks.
The raw LS/PS exceptions below also remain: preserving U+FEFF does not make a refused LS/PS
placement admissible. These are signed requirements for the proposed decoder, not a claim that
the repaired implementation has passed qualification.

## Raw line and paragraph separators

The proposed shared, strict definition and organization readers read raw LS (U+2028) and PS
(U+2029) inside supported quoted or block scalar values as orch 1.0's libyaml reader does.
In quoted values, blanks beside a separator are dropped and the separator is not folded to a
space. Literal blocks retain the separator verbatim; folded blocks follow 1.0's folding and
chomping rules. Raw LS/PS are not ordinary scalar characters with surrounding blanks preserved.

A raw LS or PS alone on its own column-zero line inside a quoted value of a block mapping entry is
read. `k: 'a\n{B}\n  b'\n`, `k: 'a\n{B}\nb'\n` and `n:\n  k: 'a\n{B}\nb'\n`, single- or
double-quoted, each decode the value to `a{B}\nb`. Here `\n` is an actual LF and `{B}` one raw LS or
PS. A quoted value in a flow mapping or at the top of a sequence (`{k: 'a\n{B}\nb'}\n`,
`- 'a\n{B}\nb'\n`) is also read. These are measured cases, not a guarantee for every column-zero
shape.

Other raw LS/PS uses are refused as `line_break` (limit 0, observed 1):

- Plain scalars and mapping keys, including quoted keys.
- Comments, directives, block-scalar headers and positions between tokens.
- Scalars starting at column zero, scalars the correction cannot read, and block scalars whose
  end differs between the two parsers.
- Documents containing raw LS/PS that the safe parser refuses, and own-line separators in a
  quoted continuation the correction does not cover. Measured examples are `k:\n  - 'a\n{B}\nb'\n`
  (a quoted item nested under a mapping key) and `'a\n{B}\nb': v\n` (a quoted key).

These are residual compatibility refusals: some such files are readable by 1.0. Other existing
reader checks still apply, including the organization reader's requirement for a mapping root.
The correction refuses work over its live-byte allowance as `line_break_memory`, reporting the
limit and attempted live-byte charge. The allowance is 776 bytes for each byte of the reader's
original source input length, plus a fixed part of 64 KiB for the parser's stacks and tables,
about 16 bytes for each of at most 1,024 open collections, and a few bytes of scratch. The
correction can render text up to twice the source length and parses it again, so the default
allowance adds headroom for that second parser: a further 768 bytes for each source byte, never
raising the total above 15,610,460 bytes. A source whose allowance already exceeds that cap keeps
the allowance above, with no headroom added. A limit that a caller sets explicitly is applied as given,
without this headroom. The allowance is separate from the constructed-value budgets and is not a
whole-process RAM limit.

The final parser is always reserved for the length of the private text it actually reads. When
escaping a corrected scalar would make that reservation exceed the default allowance, the reader
first measures a more compact spelling. Printable values without folding characters can use single
quotes, doubling embedded apostrophes. In this private spelling the pinned parser reads LS and PS as
literal data; their whitespace and folding semantics have already been corrected. If neither spelling
fits, the reader retains the nonexpanding parser view and supplies the corrected scalar value after
its event passes policy checks. This also preserves values containing tabs, retained newlines or BOM
characters. The complete source is validated before this mode is selected. Its reusable scalar workspace
is reserved before opening the event stream; no corrected-value list or expanded parser text is retained.
Selection uses the original source length and default formula, independently of a caller's explicit limit.
Measuring, building and event correction keep actual-view charges unconditional; explicit limits still
refuse before any allocation that would exceed them.

### Writer output can still be refused

Three measured string shapes written by `write_yaml` produce block scalars with a raw separator
at column zero and are refused as `line_break` by all three ordinary readers:

- `alpha\n{B}beta`
- `{B}\n{B}`
- `multi\n\n{B}\n\nline`

Here `\n` denotes an actual LF and `{B}` one raw LS or PS in the original string. These are
shape notation, not YAML escapes to paste into a file. The writer emits these shapes using `|-`
or `|2+`; the parsers disagree about where the resulting block ends. Writer output is therefore
not a guarantee that every raw LS/PS value can be loaded.

Preserve the original and edit a copy. To retain a separator in a refused scalar, use a
double-quoted scalar with YAML's `\L` (LS) or `\P` (PS) escape, checking the decoded value after
editing. Do not replace separators globally: their position can change YAML structure.
The importer is unchanged: it refuses **every raw LS/PS**, including those in otherwise supported
quoted or block values, as `line_break` (limit 0, observed 1). Escaped `\L` and `\P` in a
double-quoted scalar are not raw separators in the source.

## Accepted differences in hand-edited YAML

The proposed readers retain these known differences from orch 1.0 for hand-edited or third-party
files. They are accepted compatibility differences, not a claim that the amendment has shipped or
passed qualification. The examples below concern LF line breaks and raw NEL read as LF; they do not
define the policy for raw LS (U+2028) or PS (U+2029).

**Notation:** inside the inline source examples, `\n` denotes one actual LF and spaces are literal.
It is a display convention, not a YAML escape to paste into a file. In a decoded string, `"\n"` means
one LF character; `""` means an empty string.

### Continuations at column zero can be refused

The shared, strict definition and organization readers read `note: {a: 'x\ny'}\n` as a mapping
whose nested value is `x y`. Double quotes give the same value. With a literal U+FEFF immediately
before `y`, the value retains that character after the space. The importer accepts all four forms.
Here `\n` represents an LF byte.

The ordinary readers refuse the column-zero continuations in `k: ['a\nb', c]\n` and
`k: ["a\nb", c]\n`. They also refuse `a: [1,\n2]\n` and `a: {b: 1,\nc: 2}\n`. Indent a
continuation when editing a copy, then check the resulting value before loading it.

### Measured multiline flow keys can be accepted

In the comparison with 1.0, the shared and strict readers accept eight multiline implicit flow-key
fixtures that 1.0 refuses. Those eight fixtures contain five distinct source shapes:

- `{'a\nb': 1}\n` (two fixtures).
- `{"a\nb": 1}\n` (two fixtures).
- `{a\nb: 1}\n` (two fixtures).
- `[{'a\nb': 1}]\n` (one fixture).
- `k: {x: {'a\nb': 1}}\n` (one fixture).

Each accepted key reads as `"a b"`. The organization reader accepts seven of the eight fixtures; it
refuses the top-level sequence `[{'a\nb': 1}]\n`, since it requires a mapping. These are counts of
measured fixtures, not an exhaustive list of accepted multiline keys. Keep an implicit key on one
line when a file must also be readable by 1.0.

### Blank block scalars can yield an LF instead of an empty string

All three ordinary readers return `"\n"` where 1.0 returns `""` in six measured whitespace-only block
scalar cases. Five use a literal block (`|`); one uses a folded block (`>`):

- `k: |\n  \n\n`
- `k: |\n  \n\n  \n`
- `k: |\n   \n  \n`
- `k: >\n  \n\n`
- `k: |\n\n  \n\n\n`
- `k: |2\n  \n\n`

Use an explicit empty quoted string (`k: ""`) if an empty value is intended, and check the decoded
value after editing. Do not assume that every whitespace-only block scalar has this result.

These ordinary-reader differences do not relax import checks: the importer refuses the eight
multiline implicit-key fixtures as `implicit_key` and the six blank-block fixtures as
`block_scalar_blank`.

## Migrate a hand-edited file

1. Preserve the original file. Work on a copy of the stored entity, configuration, authored definition or
   template; the reader never rewrites it for you.
2. Give each repeated anchor definition its own distinct permitted name. Update every alias to the
   definition it was intended to reference. Do not globally replace a name without checking its uses.
3. Replace directive handles only after checking tag semantics. Direct tags remain possible only in the
   shared reader; strict definitions and importer YAML already forbid explicit tags.
4. Check resulting values before loading or importing the copy, including overrides supplied by merge
   keys. Unique permitted anchors, aliases and ordinary merges remain supported within the budgets.

A repeated definition is reported by the importer as `anchor_repeat` (limit 1, observed 2); inability to
match definitions reliably is `anchor_alignment` (limit 0, observed 1). These are stricter than 1.0.
Budget refusals must identify their rule and limit; they return no partial value and do not rewrite the
source, truncate it or retry it as another language. The proposed additional rules are `directive` and `anchor_name` (limit 0, observed 1), and
`expanded_tag_bytes` (the tag-byte ceiling and the first over-limit charge). Decoder limits use
`expanded_nodes`, `expanded_bytes` and `depth`; the source size is `bytes`, the alias count `aliases` and an
explicit tag where none is allowed `tag`. Verify these identities against the integrated reader
before publishing this guide as installed-version documentation. `%YAML` handling is unchanged.

The importer retains its stricter expanded-byte, depth, tag and document-count rules. This YAML amendment
does not reduce the accepted JSON state size (16,777,216 source bytes, depth 64, 1,000,000 nodes). Resource
qualification and the final installed-command/rollback checks remain outstanding.
