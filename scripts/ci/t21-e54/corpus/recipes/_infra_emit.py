"""`serde_yaml_ng::to_string` and the repository's YAML writer, for the orch-infra families.

Port of the sources below. The two crates are the registry crates the public `Cargo.lock` pins (crates.io,
checksums in that file; every function named here exists in them):
  serde_yaml_ng 0.10.0  (sha256 7b4db627b98b36d4203a7b458cf3573730f2bb591b28871d916dfa9efabfd41f)
  unsafe-libyaml 0.2.11 (sha256 673aac59facbab8a9007c7f6108d11f63b603f7cabff99fabf650fea5c32b861)
The repository file is public, cited by git blob id in `../rust_source_pins.tsv` (rows `_infra_emit`).
  serde_yaml_ng 0.10.0  src/ser.rs
    Serializer::serialize_str            -> infer_str_style
    Serializer::serialize_{i64,u64,bool} -> scalar_of
  serde_yaml_ng 0.10.0  src/de.rs
    visit_untagged_scalar / parse_null / parse_bool / visit_int / parse_f64
    / digits_but_not_number              -> infer_str_style and its helpers
  unsafe-libyaml 0.2.11  src/emitter.rs  (the emitter serde_yaml_ng drives)
    yaml_emitter_analyze_scalar          -> analyze_scalar
    yaml_emitter_select_scalar_style     -> Emitter._select_style
    yaml_emitter_check_simple_key        -> Emitter._simple_key
    yaml_emitter_increase_indent         -> Emitter._increase_indent
    yaml_emitter_write_indent/_indicator -> Emitter._write_indent/_write_indicator
    PUT / PUT_BREAK / WRITE / WRITE_BREAK-> Emitter._put/_put_break/_write/_write_break
    yaml_emitter_write_plain_scalar      -> Emitter._write_plain
    yaml_emitter_write_single_quoted_... -> Emitter._write_single_quoted
    yaml_emitter_write_double_quoted_... -> Emitter._write_double_quoted
    yaml_emitter_write_block_scalar_hints-> Emitter._write_block_scalar_hints
    yaml_emitter_write_literal_scalar    -> Emitter._write_literal
    the STREAM/DOCUMENT and block/flow collection states -> Emitter._emit_*
  crates/orch-infra/src/storage/fs_utils.rs
    write_yaml / write_yaml_with_mode    -> write_yaml
    quote_ambiguous_scalars              -> quote_ambiguous_scalars
    rewrite_value_scalar                 -> _rewrite_value_scalar
    find_value_start                     -> _find_value_start
    is_plain_scalar                      -> _is_plain_scalar
    is_yaml11_timestamp                  -> is_yaml11_timestamp

The emitter settings are serde_yaml_ng's (src/libyaml/emitter.rs): UTF-8, unicode output on
(a printable non-ASCII character is written as itself), width -1, which the stream start
turns into INT_MAX, so no line of a quoted or plain scalar is ever wrapped; indent 2; line
break LF; not canonical. Columns count characters, as libyaml's WRITE does.

`_e48_libyaml.py` is a narrower port of the same emitter, written in parallel for the e48
family: it covers a root block mapping of scalars and empty flow sequences only. This
module also emits non-empty block sequences, nested block mappings and flow collections,
and infers the single-quoted style serde_yaml_ng asks for when a string would otherwise
read back as a number, a bool or null.
"""

BEST_INDENT = 2
SIMPLE_KEY_MAX = 128

ANY = 'any'
PLAIN = 'plain'
SINGLE = 'single'
DOUBLE = 'double'
LITERAL = 'literal'

BREAKS = '\r\n\x85  '


def is_break(ch):
    return ch in BREAKS


def is_printable(ch):
    """libyaml's IS_PRINTABLE, with unicode output on."""
    code = ord(ch)
    if code == 0x0A or 0x20 <= code <= 0x7E:
        return True
    if 0xA0 <= code <= 0xD7FF:
        return True
    if 0xE000 <= code <= 0xFFFD and code != 0xFEFF:
        return True
    return 0x10000 <= code <= 0x10FFFF


# -- serde_yaml_ng's style inference ------------------------------------------------------


def _digits_but_not_number(scalar):
    """`de::digits_but_not_number`: a leading zero before more digits, so `012` stays a
    string."""
    unsigned = scalar[1:] if scalar[:1] in ('-', '+') else scalar
    return (
        len(unsigned) > 1
        and unsigned[0] == '0'
        and all(c in '0123456789' for c in unsigned[1:])
    )


def _from_str_radix(text, radix):
    """Rust's `{integer}::from_str_radix`: an optional sign, then at least one digit of the
    radix, and nothing else."""
    sign, body = (text[0], text[1:]) if text[:1] in ('+', '-') else ('', text)
    digits = '0123456789abcdefghijklmnopqrstuvwxyz'[:radix]
    if not body or any(c.lower() not in digits for c in body):
        return None
    return int(sign + body, radix)


def _parse_unsigned_int(scalar):
    """`de::visit_int`'s u64 half."""
    unpositive = scalar[1:] if scalar.startswith('+') else scalar
    for prefix, radix in (('0x', 16), ('0o', 8), ('0b', 2)):
        if unpositive.startswith(prefix):
            rest = unpositive[len(prefix):]
            if rest[:1] in ('+', '-'):
                return None
            return _from_str_radix(rest, radix)
    if unpositive[:1] in ('+', '-') or _digits_but_not_number(scalar):
        return None
    value = _from_str_radix(unpositive, 10)
    return value if value is not None and value >= 0 else None


def _parse_negative_int(scalar):
    """`de::visit_int`'s i64 half."""
    for prefix, radix in (('-0x', 16), ('-0o', 8), ('-0b', 2)):
        if scalar.startswith(prefix):
            return _from_str_radix('-' + scalar[len(prefix):], radix)
    if _digits_but_not_number(scalar):
        return None
    value = _from_str_radix(scalar, 10)
    return value if value is not None and value < 0 else None


def _parse_f64(scalar):
    """`de::parse_f64`: the YAML 1.1 infinities and NaN, else Rust's `f64::from_str`
    restricted to a finite value. Rust accepts neither `_` nor surrounding space."""
    unpositive = scalar
    if scalar.startswith('+'):
        unpositive = scalar[1:]
        if unpositive[:1] in ('+', '-'):
            return None
    if unpositive in ('.inf', '.Inf', '.INF'):
        return float('inf')
    if scalar in ('-.inf', '-.Inf', '-.INF'):
        return float('-inf')
    if scalar in ('.nan', '.NaN', '.NAN'):
        return float('nan')
    if unpositive.strip() != unpositive or '_' in unpositive:
        return None
    if unpositive.lower().lstrip('+-') in ('inf', 'infinity', 'nan'):
        return None
    try:
        return float(unpositive)
    except ValueError:
        return None


def infer_str_style(value):
    """`Serializer::serialize_str`: a literal block when the text holds an LF, else the
    style `de::visit_untagged_scalar` resolves to — single-quoted for anything that would
    read back as null, a bool or a number, and Any (libyaml decides) for the rest."""
    if '\n' in value:
        return LITERAL
    if value == '' or value in ('~', 'null', 'Null', 'NULL'):
        return SINGLE
    if value in ('true', 'True', 'TRUE', 'false', 'False', 'FALSE'):
        return SINGLE
    if _parse_unsigned_int(value) is not None or _parse_negative_int(value) is not None:
        return SINGLE
    if not _digits_but_not_number(value) and _parse_f64(value) is not None:
        return SINGLE
    return SINGLE if _digits_but_not_number(value) else ANY


# -- libyaml's scalar analysis ------------------------------------------------------------


class ScalarData:
    """The `scalar_data` fields `yaml_emitter_analyze_scalar` fills in."""

    __slots__ = (
        'length',
        'multiline',
        'flow_plain_allowed',
        'block_plain_allowed',
        'single_quoted_allowed',
        'block_allowed',
    )


def analyze_scalar(value):
    data = ScalarData()
    data.length = len(value.encode())
    if value == '':
        data.multiline = False
        data.flow_plain_allowed = False
        data.block_plain_allowed = True
        data.single_quoted_allowed = True
        data.block_allowed = False
        return data

    block_indicators = flow_indicators = False
    line_breaks = special_characters = False
    leading_space = leading_break = trailing_space = trailing_break = False
    break_space = space_break = False
    previous_space = previous_break = False
    preceded_by_whitespace = True
    end = len(value)

    def blankz(at):
        return at >= end or value[at] in ' \t' or is_break(value[at])

    if value[:3] in ('---', '...'):
        block_indicators = flow_indicators = True
    followed_by_whitespace = blankz(1)
    for index, ch in enumerate(value):
        if index == 0:
            if ch in '#,[]{}&*!|>\'"%@`':
                flow_indicators = block_indicators = True
            if ch in '?:':
                flow_indicators = True
                if followed_by_whitespace:
                    block_indicators = True
            if ch == '-' and followed_by_whitespace:
                flow_indicators = block_indicators = True
        else:
            if ch in ',?[]{}':
                flow_indicators = True
            if ch == ':':
                flow_indicators = True
                if followed_by_whitespace:
                    block_indicators = True
            if ch == '#' and preceded_by_whitespace:
                flow_indicators = block_indicators = True

        if not is_printable(ch):
            special_characters = True
        if is_break(ch):
            line_breaks = True

        if ch == ' ':
            leading_space = leading_space or index == 0
            trailing_space = trailing_space or index == end - 1
            break_space = break_space or previous_break
            previous_space, previous_break = True, False
        elif is_break(ch):
            leading_break = leading_break or index == 0
            trailing_break = trailing_break or index == end - 1
            space_break = space_break or previous_space
            previous_space, previous_break = False, True
        else:
            previous_space = previous_break = False

        preceded_by_whitespace = ch in ' \t' or is_break(ch)
        followed_by_whitespace = blankz(index + 2)

    data.multiline = line_breaks
    data.flow_plain_allowed = True
    data.block_plain_allowed = True
    data.single_quoted_allowed = True
    data.block_allowed = True
    if leading_space or leading_break or trailing_space or trailing_break:
        data.flow_plain_allowed = data.block_plain_allowed = False
    if trailing_space:
        data.block_allowed = False
    if break_space:
        data.flow_plain_allowed = data.block_plain_allowed = False
        data.single_quoted_allowed = False
    if space_break or special_characters:
        data.flow_plain_allowed = data.block_plain_allowed = False
        data.single_quoted_allowed = data.block_allowed = False
    if line_breaks:
        data.flow_plain_allowed = data.block_plain_allowed = False
    if flow_indicators:
        data.flow_plain_allowed = False
    if block_indicators:
        data.block_plain_allowed = False
    return data


# -- the document model ------------------------------------------------------------------


class Scalar:
    __slots__ = ('value', 'style')

    def __init__(self, value, style=ANY):
        self.value = value
        self.style = style


def string_scalar(value):
    return Scalar(value, infer_str_style(value))


def int_scalar(value):
    return Scalar(str(value), PLAIN)


def bool_scalar(value):
    return Scalar('true' if value else 'false', PLAIN)


def scalar_of(node):
    """The scalar a Rust value serializes to, for the types these documents hold."""
    if node is None:
        return Scalar('null', PLAIN)
    if isinstance(node, Scalar):
        return node
    if isinstance(node, bool):
        return bool_scalar(node)
    if isinstance(node, int):
        return int_scalar(node)
    if isinstance(node, str):
        return string_scalar(node)
    raise TypeError(type(node))


_DOUBLE_QUOTED_ESCAPES = {
    0x00: '0',
    0x07: 'a',
    0x08: 'b',
    0x09: 't',
    0x0A: 'n',
    0x0B: 'v',
    0x0C: 'f',
    0x0D: 'r',
    0x1B: 'e',
    0x22: '"',
    0x5C: '\\',
    0x85: 'N',
    0xA0: '_',
    0x2028: 'L',
    0x2029: 'P',
}


class Emitter:
    """The emitter state the ported functions read and write.

    A node is a `dict` (mapping), a `list` (sequence), a `Scalar`, or a value `scalar_of`
    turns into one. A mapping or sequence is emitted in block style unless it is empty or
    stands inside a flow collection, which is what libyaml does for the Any style
    serde_yaml_ng asks for.
    """

    def __init__(self):
        self.out = []
        self.column = 0
        self.whitespace = True
        self.indention = True
        self.indent = -1
        self.indents = []
        self.flow_level = 0
        self.simple_key_context = False
        self.mapping_context = False

    # -- the output primitives
    def _put(self, ch):
        self.out.append(ch)
        self.column += 1

    def _put_break(self):
        self.out.append('\n')
        self.column = 0

    def _write(self, ch):
        self.out.append(ch)
        self.column += 1

    def _write_break(self, ch):
        """WRITE_BREAK: an LF becomes the emitter's line break, any other break is copied
        as it stands — which is how a raw NEL, LS or PS survives."""
        if ch == '\n':
            self._put_break()
        else:
            self.out.append(ch)
            self.column = 0

    def _write_indent(self):
        indent = self.indent if self.indent >= 0 else 0
        if (
            not self.indention
            or self.column > indent
            or (self.column == indent and not self.whitespace)
        ):
            self._put_break()
        while self.column < indent:
            self._put(' ')
        self.whitespace = True
        self.indention = True

    def _write_indicator(self, indicator, need_whitespace, is_whitespace, is_indention):
        if need_whitespace and not self.whitespace:
            self._put(' ')
        for ch in indicator:
            self._write(ch)
        self.whitespace = is_whitespace
        self.indention = self.indention and is_indention

    def _increase_indent(self, flow, indentless):
        self.indents.append(self.indent)
        if self.indent < 0:
            self.indent = BEST_INDENT if flow else 0
        elif not indentless:
            self.indent += BEST_INDENT

    # -- the scalar writers
    def _write_plain(self, value):
        breaks = False
        if not self.whitespace and (value != '' or self.flow_level != 0):
            self._put(' ')
        for ch in value:
            if ch == ' ':
                self._write(ch)
            elif is_break(ch):
                if not breaks and ch == '\n':
                    self._put_break()
                self._write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self._write_indent()
                self._write(ch)
                self.indention = False
                breaks = False
        self.whitespace = False
        self.indention = False

    def _write_single_quoted(self, value):
        breaks = False
        self._write_indicator("'", True, False, False)
        for ch in value:
            if ch == ' ':
                self._write(ch)
            elif is_break(ch):
                if not breaks and ch == '\n':
                    self._put_break()
                self._write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self._write_indent()
                if ch == "'":
                    self._put("'")
                self._write(ch)
                self.indention = False
                breaks = False
        if breaks:
            self._write_indent()
        self._write_indicator("'", False, False, False)
        self.whitespace = False
        self.indention = False

    def _write_double_quoted(self, value):
        self._write_indicator('"', True, False, False)
        for ch in value:
            code = ord(ch)
            if not is_printable(ch) or code == 0xFEFF or is_break(ch) or ch in '"\\':
                self._put('\\')
                escape = _DOUBLE_QUOTED_ESCAPES.get(code)
                if escape is not None:
                    self._put(escape)
                elif code <= 0xFF:
                    self._put('x')
                    width = 2
                elif code <= 0xFFFF:
                    self._put('u')
                    width = 4
                else:
                    self._put('U')
                    width = 8
                if escape is None:
                    for digit in '%0*X' % (width, code):
                        self._put(digit)
            else:
                self._write(ch)
        self._write_indicator('"', False, False, False)
        self.whitespace = False
        self.indention = False

    def _write_block_scalar_hints(self, value):
        if value[:1] == ' ' or (value != '' and is_break(value[0])):
            self._write_indicator(str(BEST_INDENT), False, False, False)
        if value == '' or not is_break(value[-1]):
            self._write_indicator('-', False, False, False)
        elif len(value) == 1 or is_break(value[-2]):
            self._write_indicator('+', False, False, False)

    def _write_literal(self, value):
        breaks = True
        self._write_indicator('|', True, False, False)
        self._write_block_scalar_hints(value)
        self._put_break()
        self.indention = True
        self.whitespace = True
        for ch in value:
            if is_break(ch):
                self._write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self._write_indent()
                self._write(ch)
                self.indention = False
                breaks = False

    # -- the nodes
    def _select_style(self, style, data):
        """`yaml_emitter_select_scalar_style`, without the canonical and tag branches:
        serde_yaml_ng emits no tag here and never sets canonical."""
        if style == ANY:
            style = PLAIN
        if self.simple_key_context and data.multiline:
            style = DOUBLE
        if style == PLAIN:
            if (self.flow_level != 0 and not data.flow_plain_allowed) or (
                self.flow_level == 0 and not data.block_plain_allowed
            ):
                style = SINGLE
            if data.length == 0 and (self.flow_level != 0 or self.simple_key_context):
                style = SINGLE
        if style == SINGLE and not data.single_quoted_allowed:
            style = DOUBLE
        if style == LITERAL and (
            not data.block_allowed or self.flow_level != 0 or self.simple_key_context
        ):
            style = DOUBLE
        return style

    def _emit_scalar(self, scalar):
        data = analyze_scalar(scalar.value)
        style = self._select_style(scalar.style, data)
        self._increase_indent(True, False)
        if style == PLAIN:
            self._write_plain(scalar.value)
        elif style == SINGLE:
            self._write_single_quoted(scalar.value)
        elif style == DOUBLE:
            self._write_double_quoted(scalar.value)
        else:
            self._write_literal(scalar.value)
        self.indent = self.indents.pop()

    def _simple_key(self, node):
        """`yaml_emitter_check_simple_key`, for the keys these documents hold."""
        if isinstance(node, (list, dict)):
            return not node
        scalar = scalar_of(node)
        data = analyze_scalar(scalar.value)
        return not data.multiline and data.length <= SIMPLE_KEY_MAX

    def _emit_node(self, node, mapping, simple_key):
        self.mapping_context = mapping
        self.simple_key_context = simple_key
        if isinstance(node, list):
            self._emit_sequence(node)
        elif isinstance(node, dict):
            self._emit_mapping(node)
        else:
            self._emit_scalar(scalar_of(node))

    def _emit_sequence(self, items):
        if self.flow_level != 0 or not items:
            self._write_indicator('[', True, True, False)
            self._increase_indent(True, False)
            self.flow_level += 1
            for index, item in enumerate(items):
                if index:
                    self._write_indicator(',', False, False, False)
                self._emit_node(item, False, False)
            self.flow_level -= 1
            self.indent = self.indents.pop()
            self._write_indicator(']', False, False, False)
            return
        # A block sequence inside a block mapping value is written at the key's indent.
        self._increase_indent(False, self.mapping_context and not self.indention)
        for item in items:
            self._write_indent()
            self._write_indicator('-', True, False, True)
            self._emit_node(item, False, False)
        self.indent = self.indents.pop()

    def _emit_mapping(self, pairs):
        items = list(pairs.items())
        if self.flow_level != 0 or not items:
            self._write_indicator('{', True, True, False)
            self._increase_indent(True, False)
            self.flow_level += 1
            for index, (key, value) in enumerate(items):
                if index:
                    self._write_indicator(',', False, False, False)
                self._emit_key(key, inline=True)
                self._emit_node(value, True, False)
            self.flow_level -= 1
            self.indent = self.indents.pop()
            self._write_indicator('}', False, False, False)
            return
        self._increase_indent(False, False)
        for key, value in items:
            self._write_indent()
            self._emit_key(key, inline=False)
            self._emit_node(value, True, False)
        self.indent = self.indents.pop()

    def _emit_key(self, key, inline):
        if self._simple_key(key):
            self._emit_node(key, True, True)
            self._write_indicator(':', False, False, False)
            return
        self._write_indicator('?', True, False, not inline)
        self._emit_node(key, True, False)
        if not inline:
            self._write_indent()
        self._write_indicator(':', True, False, not inline)


def to_string(node):
    """`serde_yaml_ng::to_string`: one implicit document, flushed by DOCUMENT-END.

    `to_string` goes through `to_writer`, which drops the serializer without emitting
    STREAM-END, so the `...` that a `+`-chomped open-ended document would get at
    STREAM-END is never written.
    """
    emitter = Emitter()
    emitter._emit_node(node, False, False)
    emitter._write_indent()
    return ''.join(emitter.out)


# -- the repository's writer -------------------------------------------------------------


def write_yaml(node):
    """`fs_utils::write_yaml`: `serde_yaml_ng::to_string`, then the ambiguous-scalar quoting.
    The atomic write that follows only puts those bytes on disk."""
    return quote_ambiguous_scalars(to_string(node))


def _split_inclusive(text):
    """Rust's `str::split_inclusive('\\n')`: the break stays on its line, and an empty
    tail yields nothing."""
    lines = text.split('\n')
    pieces = [line + '\n' for line in lines[:-1]]
    if lines[-1]:
        pieces.append(lines[-1])
    return pieces


def quote_ambiguous_scalars(yaml):
    """Quote every value-position plain scalar that YAML 1.1 would read as a timestamp,
    leaving block-scalar content alone."""
    out = []
    block_indent = None
    for line in _split_inclusive(yaml):
        body, newline = (line[:-1], '\n') if line.endswith('\n') else (line, '')
        indent = len(body) - len(body.lstrip())
        if block_indent is not None:
            # Blank lines and more-indented lines are still block content.
            if not body.strip() or indent > block_indent:
                out.append(line)
                continue
            block_indent = None
        rewritten, is_block_header = _rewrite_value_scalar(body)
        if is_block_header:
            block_indent = indent
            out.append(line)
        elif rewritten is None:
            out.append(line)
        else:
            out.append(rewritten + newline)
    return ''.join(out)


def _rewrite_value_scalar(body):
    """`rewrite_value_scalar`, as `(rewritten or None, is_block_header)`."""
    value_start = _find_value_start(body)
    if value_start is None:
        return None, False
    raw = body[value_start:]
    value = raw.rstrip(' \t')
    trailing = raw[len(value):]
    if value[:1] in ('|', '>'):
        return None, True
    if not _is_plain_scalar(value) or not is_yaml11_timestamp(value):
        return None, False
    return "%s'%s'%s" % (body[:value_start], value, trailing), False


def _find_value_start(body):
    """Where the value of `key: value` (or of `- item`) starts, ignoring a `: ` inside
    quotes. `None` when the line holds no value."""
    stripped = body.lstrip()
    if not stripped:
        return None
    at = len(body) - len(stripped)
    sequence_value_start = None
    if body[at] == '-':
        following = body[at + 1] if at + 1 < len(body) else None
        if following == ' ':
            at += 2
            sequence_value_start = at
        elif following is None:
            return None
    quote = None
    index = at
    while index < len(body):
        ch = body[index]
        if quote is not None:
            if ch == quote:
                quote = None
        elif ch in '\'"':
            quote = ch
        elif ch == ':' and body[index + 1:index + 2] == ' ':
            return index + 2
        index += 1
    return sequence_value_start


def _is_plain_scalar(value):
    return value != '' and value[0] not in '\'"[{|>&*!#'


def is_yaml11_timestamp(value):
    """`is_yaml11_timestamp`: libyaml's timestamp resolver, over the scalar's bytes."""
    data = value.encode()
    end = len(data)

    def digit(at):
        return at < end and 0x30 <= data[at] <= 0x39

    def one_or_two_digits(at):
        if not digit(at):
            return None
        return at + 2 if digit(at + 1) else at + 1

    if not all(digit(i) for i in range(4)):
        return False
    if end <= 4 or data[4] != 0x2D:  # '-'
        return False
    at = one_or_two_digits(5)
    if at is None or at >= end or data[at] != 0x2D:
        return False
    at = one_or_two_digits(at + 1)
    if at is None:
        return False
    if at == end:
        return end == 10
    if data[at] in (0x54, 0x74):  # 'T', 't'
        at += 1
    elif data[at] in (0x20, 0x09):
        while at < end and data[at] in (0x20, 0x09):
            at += 1
    else:
        return False
    at = one_or_two_digits(at)
    if at is None or at >= end or data[at] != 0x3A:  # ':'
        return False
    at += 1
    if not (digit(at) and digit(at + 1)):
        return False
    at += 2
    if at >= end or data[at] != 0x3A:
        return False
    at += 1
    if not (digit(at) and digit(at + 1)):
        return False
    at += 2
    if at < end and data[at] == 0x2E:  # '.'
        at += 1
        while digit(at):
            at += 1
    while at < end and data[at] in (0x20, 0x09):
        at += 1
    if at == end:
        return True
    if data[at] == 0x5A:  # 'Z'
        at += 1
    elif data[at] in (0x2D, 0x2B):  # '-', '+'
        at = one_or_two_digits(at + 1)
        if at is None:
            return False
        if at < end and data[at] == 0x3A:
            at += 1
            if not (digit(at) and digit(at + 1)):
                return False
            at += 2
    else:
        return False
    return at == end
