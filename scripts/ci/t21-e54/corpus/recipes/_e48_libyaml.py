"""The libyaml emitter as `serde_yaml_ng` drives it — enough of it to write a struct file.

Port of `unsafe-libyaml` 0.2.11 `src/emitter.rs` (the registry crate `serde_yaml_ng` 0.10.0 emits
through; crates.io checksums 673aac59... and 7b4db627..., as pinned in the public `Cargo.lock`) for the
one document shape the repository's writer produces: a root block mapping whose keys are scalars and
whose values are scalars or an empty flow sequence.

Ported, function for function:
  yaml_emitter_analyze_scalar            -> analyze_scalar
  yaml_emitter_select_scalar_style       -> select_scalar_style
  yaml_emitter_check_simple_key          -> check_simple_key
  yaml_emitter_increase_indent           -> Emitter.increase_indent
  yaml_emitter_write_indent/_indicator   -> Emitter.write_indent/write_indicator
  PUT / PUT_BREAK / WRITE / WRITE_BREAK  -> Emitter.put/put_break/write/write_break
  yaml_emitter_write_plain_scalar        -> Emitter.write_plain_scalar
  yaml_emitter_write_single_quoted_scalar-> Emitter.write_single_quoted_scalar
  yaml_emitter_write_double_quoted_scalar-> Emitter.write_double_quoted_scalar
  yaml_emitter_write_block_scalar_hints  -> Emitter.write_block_scalar_hints
  yaml_emitter_write_literal_scalar      -> Emitter.write_literal_scalar
  the state machine for STREAM/DOCUMENT start and end, block mapping key and value, and an
  empty flow sequence                    -> Emitter.document / block_mapping / empty_flow_sequence

The emitter settings are `serde_yaml_ng`'s (src/libyaml/emitter.rs): UTF-8, unicode output
on (so a printable non-ASCII character is written as itself, not escaped), width -1, which
`yaml_emitter_emit_stream_start` turns into INT_MAX — no line of a quoted or plain scalar is
ever wrapped — indent 2, line break LF, not canonical. Columns count characters, as `WRITE`
does (it adds 1 per character copied, whatever its byte width).

A folded scalar is not ported: `serde_yaml_ng` asks for Any, Plain, SingleQuoted or Literal
only, and a Literal falls back to DoubleQuoted, never to Folded.
"""

INT_MAX = 2**31 - 1
BEST_INDENT = 2
SIMPLE_KEY_MAX = 128

ANY, PLAIN, SINGLE_QUOTED, DOUBLE_QUOTED, LITERAL = range(5)

BREAKS = '\r\n\x85\u2028\u2029'


def is_break(ch):
    """IS_BREAK: CR, LF, NEL, LS, PS."""
    return ch in BREAKS


def is_printable(ch):
    """IS_PRINTABLE, in code points: LF, ASCII graphic and space, U+00A0..U+D7FF,
    U+E000..U+FFFD except U+FEFF, and every astral plane."""
    o = ord(ch)
    if o == 0x0A or 0x20 <= o <= 0x7E:
        return True
    if o < 0xA0:
        return False
    if o <= 0xD7FF:
        return True
    if 0xE000 <= o <= 0xFFFD:
        return o != 0xFEFF
    return o >= 0x10000


def _blankz(text, at):
    """IS_BLANKZ_AT. Past the end is the NUL terminator libyaml reads there."""
    if at >= len(text):
        return True
    return text[at] in ' \t' or is_break(text[at])


class ScalarData:
    """`emitter.scalar_data`: the text, its byte length and what styles may hold it."""

    __slots__ = (
        'value',
        'length',
        'multiline',
        'flow_plain_allowed',
        'block_plain_allowed',
        'single_quoted_allowed',
        'block_allowed',
        'requested',
    )

    def __init__(self, value, requested):
        self.value = value
        self.length = len(value.encode())
        self.requested = requested


def analyze_scalar(value, requested=ANY, unicode_output=True):
    """yaml_emitter_analyze_scalar. `requested` is the style of the scalar event."""
    data = ScalarData(value, requested)
    if not value:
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

    if value.startswith('---') or value.startswith('...'):
        block_indicators = True
        flow_indicators = True

    last = len(value) - 1
    preceded_by_whitespace = True
    followed_by_whitespace = _blankz(value, 1)
    for i, ch in enumerate(value):
        if i == 0:
            if ch in '#,[]{}&*!|>\'"%@`':
                flow_indicators = True
                block_indicators = True
            if ch in '?:':
                flow_indicators = True
                if followed_by_whitespace:
                    block_indicators = True
            if ch == '-' and followed_by_whitespace:
                flow_indicators = True
                block_indicators = True
        else:
            if ch in ',?[]{}':
                flow_indicators = True
            if ch == ':':
                flow_indicators = True
                if followed_by_whitespace:
                    block_indicators = True
            if ch == '#' and preceded_by_whitespace:
                flow_indicators = True
                block_indicators = True

        if not is_printable(ch) or (not unicode_output and ord(ch) > 0x7F):
            special_characters = True
        if is_break(ch):
            line_breaks = True

        if ch == ' ':
            if i == 0:
                leading_space = True
            if i == last:
                trailing_space = True
            if previous_break:
                break_space = True
            previous_space, previous_break = True, False
        elif is_break(ch):
            if i == 0:
                leading_break = True
            if i == last:
                trailing_break = True
            if previous_space:
                space_break = True
            previous_space, previous_break = False, True
        else:
            previous_space = previous_break = False

        preceded_by_whitespace = _blankz(value, i)
        if i != last:
            followed_by_whitespace = _blankz(value, i + 2)

    data.multiline = line_breaks
    data.flow_plain_allowed = True
    data.block_plain_allowed = True
    data.single_quoted_allowed = True
    data.block_allowed = True
    if leading_space or leading_break or trailing_space or trailing_break:
        data.flow_plain_allowed = False
        data.block_plain_allowed = False
    if trailing_space:
        data.block_allowed = False
    if break_space:
        data.flow_plain_allowed = False
        data.block_plain_allowed = False
        data.single_quoted_allowed = False
    if space_break or special_characters:
        data.flow_plain_allowed = False
        data.block_plain_allowed = False
        data.single_quoted_allowed = False
        data.block_allowed = False
    if line_breaks:
        data.flow_plain_allowed = False
        data.block_plain_allowed = False
    if flow_indicators:
        data.flow_plain_allowed = False
    if block_indicators:
        data.block_plain_allowed = False
    return data


def select_scalar_style(data, flow_level, simple_key_context):
    """yaml_emitter_select_scalar_style, with no tag and not canonical (so an implicit
    plain and quoted scalar: the `!` tag branch at the end cannot be taken)."""
    style = PLAIN if data.requested == ANY else data.requested
    if simple_key_context and data.multiline:
        style = DOUBLE_QUOTED
    if style == PLAIN:
        if (flow_level and not data.flow_plain_allowed) or (
            not flow_level and not data.block_plain_allowed
        ):
            style = SINGLE_QUOTED
        if data.length == 0 and (flow_level or simple_key_context):
            style = SINGLE_QUOTED
    if style == SINGLE_QUOTED and not data.single_quoted_allowed:
        style = DOUBLE_QUOTED
    if style == LITERAL and (
        not data.block_allowed or flow_level or simple_key_context
    ):
        style = DOUBLE_QUOTED
    return style


def check_simple_key(data):
    """yaml_emitter_check_simple_key for a scalar key (no anchor, no tag)."""
    if data.multiline:
        return False
    return data.length <= SIMPLE_KEY_MAX


class EmptyFlowSequence:
    """A `SEQUENCE-START` immediately followed by its `SEQUENCE-END`: `[]`."""


EMPTY_FLOW_SEQUENCE = EmptyFlowSequence()


class Scalar:
    __slots__ = ('value', 'style')

    def __init__(self, value, style=ANY):
        self.value = value
        self.style = style


class Emitter:
    """The emitter state the ported functions read and write."""

    def __init__(self, unicode_output=True, best_width=INT_MAX):
        self.out = []
        self.column = 0
        self.whitespace = True
        self.indention = True
        self.open_ended = 0
        self.indent = -1
        self.indents = []
        self.flow_level = 0
        self.simple_key_context = False
        self.unicode_output = unicode_output
        self.best_width = best_width

    # -- the output primitives -------------------------------------------------
    def put(self, ch):
        self.out.append(ch)
        self.column += 1

    def put_break(self):
        self.out.append('\n')
        self.column = 0

    def write(self, ch):
        self.out.append(ch)
        self.column += 1

    def write_break(self, ch):
        """WRITE_BREAK: an LF becomes the emitter's line break, any other break is
        copied as it stands — which is how a raw NEL, LS or PS survives."""
        if ch == '\n':
            self.put_break()
        else:
            self.out.append(ch)
            self.column = 0

    def write_indent(self):
        indent = self.indent if self.indent >= 0 else 0
        if (
            not self.indention
            or self.column > indent
            or (self.column == indent and not self.whitespace)
        ):
            self.put_break()
        while self.column < indent:
            self.put(' ')
        self.whitespace = True
        self.indention = True

    def write_indicator(self, indicator, need_whitespace, is_whitespace, is_indention):
        if need_whitespace and not self.whitespace:
            self.put(' ')
        for ch in indicator:
            self.write(ch)
        self.whitespace = is_whitespace
        self.indention = self.indention and is_indention

    def increase_indent(self, flow, indentless):
        self.indents.append(self.indent)
        if self.indent < 0:
            self.indent = BEST_INDENT if flow else 0
        elif not indentless:
            self.indent += BEST_INDENT

    # -- the scalar writers ----------------------------------------------------
    def write_plain_scalar(self, value, allow_breaks):
        spaces = breaks = False
        if not self.whitespace and (value or self.flow_level):
            self.put(' ')
        i = 0
        while i < len(value):
            ch = value[i]
            if ch == ' ':
                if (
                    allow_breaks
                    and not spaces
                    and self.column > self.best_width
                    and not (i + 1 < len(value) and value[i + 1] == ' ')
                ):
                    self.write_indent()
                else:
                    self.write(ch)
                spaces = True
            elif is_break(ch):
                if not breaks and ch == '\n':
                    self.put_break()
                self.write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self.write_indent()
                self.write(ch)
                self.indention = False
                spaces = breaks = False
            i += 1
        self.whitespace = False
        self.indention = False

    def write_single_quoted_scalar(self, value, allow_breaks):
        spaces = breaks = False
        self.write_indicator("'", True, False, False)
        i = 0
        while i < len(value):
            ch = value[i]
            if ch == ' ':
                if (
                    allow_breaks
                    and not spaces
                    and self.column > self.best_width
                    and i != 0
                    and i != len(value) - 1
                    and not (i + 1 < len(value) and value[i + 1] == ' ')
                ):
                    self.write_indent()
                else:
                    self.write(ch)
                spaces = True
            elif is_break(ch):
                if not breaks and ch == '\n':
                    self.put_break()
                self.write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self.write_indent()
                if ch == "'":
                    self.put("'")
                self.write(ch)
                self.indention = False
                spaces = breaks = False
            i += 1
        if breaks:
            self.write_indent()
        self.write_indicator("'", False, False, False)
        self.whitespace = False
        self.indention = False

    def write_double_quoted_scalar(self, value, allow_breaks):
        spaces = False
        self.write_indicator('"', True, False, False)
        i = 0
        while i < len(value):
            ch = value[i]
            code = ord(ch)
            if (
                not is_printable(ch)
                or (not self.unicode_output and code > 0x7F)
                or code == 0xFEFF
                or is_break(ch)
                or ch == '"'
                or ch == '\\'
            ):
                self.put('\\')
                escape = _DOUBLE_QUOTED_ESCAPES.get(code)
                if escape is not None:
                    self.put(escape)
                else:
                    if code <= 0xFF:
                        self.put('x')
                        width = 2
                    elif code <= 0xFFFF:
                        self.put('u')
                        width = 4
                    else:
                        self.put('U')
                        width = 8
                    for shift in range((width - 1) * 4, -1, -4):
                        digit = (code >> shift) & 0x0F
                        self.put('0123456789ABCDEF'[digit])
                spaces = False
            elif ch == ' ':
                if (
                    allow_breaks
                    and not spaces
                    and self.column > self.best_width
                    and i != 0
                    and i != len(value) - 1
                ):
                    self.write_indent()
                    if i + 1 < len(value) and value[i + 1] == ' ':
                        self.put('\\')
                else:
                    self.write(ch)
                spaces = True
            else:
                self.write(ch)
                spaces = False
            i += 1
        self.write_indicator('"', False, False, False)
        self.whitespace = False
        self.indention = False

    def write_block_scalar_hints(self, value):
        if value and (value[0] == ' ' or is_break(value[0])):
            self.write_indicator(str(BEST_INDENT), False, False, False)
        self.open_ended = 0
        chomp = None
        if not value:
            chomp = '-'
        elif not is_break(value[-1]):
            chomp = '-'
        elif len(value) == 1 or is_break(value[-2]):
            chomp = '+'
            self.open_ended = 2
        if chomp is not None:
            self.write_indicator(chomp, False, False, False)

    def write_literal_scalar(self, value):
        breaks = True
        self.write_indicator('|', True, False, False)
        self.write_block_scalar_hints(value)
        self.put_break()
        self.indention = True
        self.whitespace = True
        for ch in value:
            if is_break(ch):
                self.write_break(ch)
                self.indention = True
                breaks = True
            else:
                if breaks:
                    self.write_indent()
                self.write(ch)
                self.indention = False
                breaks = False

    # -- the node emitters -----------------------------------------------------
    def emit_scalar(self, data, simple_key):
        """yaml_emitter_emit_scalar: select the style, indent one step for the value,
        write it, and drop the indent again."""
        self.simple_key_context = simple_key
        style = select_scalar_style(data, self.flow_level, simple_key)
        self.increase_indent(True, False)
        allow_breaks = not simple_key
        if style == PLAIN:
            self.write_plain_scalar(data.value, allow_breaks)
        elif style == SINGLE_QUOTED:
            self.write_single_quoted_scalar(data.value, allow_breaks)
        elif style == DOUBLE_QUOTED:
            self.write_double_quoted_scalar(data.value, allow_breaks)
        else:
            self.write_literal_scalar(data.value)
        self.indent = self.indents.pop()

    def empty_flow_sequence(self):
        self.simple_key_context = False
        self.write_indicator('[', True, True, False)
        self.increase_indent(True, False)
        self.flow_level += 1
        self.flow_level -= 1
        self.indent = self.indents.pop()
        self.write_indicator(']', False, False, False)

    def emit_node(self, node):
        if isinstance(node, EmptyFlowSequence):
            self.empty_flow_sequence()
        else:
            self.emit_scalar(
                analyze_scalar(node.value, node.style, self.unicode_output), False
            )

    def block_mapping(self, items):
        first = True
        for key, value in items:
            if first:
                self.increase_indent(False, False)
                first = False
            self.write_indent()
            key_data = analyze_scalar(key, ANY, self.unicode_output)
            if check_simple_key(key_data):
                self.emit_scalar(key_data, True)
                self.write_indicator(':', False, False, False)
            else:
                self.write_indicator('?', True, False, True)
                self.emit_scalar(key_data, False)
                self.write_indent()
                self.write_indicator(':', True, False, True)
            self.emit_node(value)
        self.indent = self.indents.pop()

    def document(self, items):
        """One implicit document holding a block mapping. Returns the text
        `serde_yaml_ng::to_string` would have returned.

        `to_string` goes through `to_writer`, which drops the serializer without emitting
        STREAM-END (only `Serializer::into_inner` emits it). So the `...` that
        `yaml_emitter_emit_document_start` writes at STREAM-END for a document left
        open-ended by a `+` chomp is never written here; DOCUMENT-END is the last event,
        and it is what flushes the emitter.
        """
        self.open_ended = 0
        self.block_mapping(items)
        # DOCUMENT-END, implicit.
        self.write_indent()
        if self.open_ended == 0:
            self.open_ended = 1
        return ''.join(self.out)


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


def to_string(items):
    """`serde_yaml_ng::to_string` of a struct: a root block mapping of `items`."""
    return Emitter().document(items)


def string_scalar(value):
    """`Serializer::serialize_str`: a literal block if the text holds an LF, else the
    style libyaml infers. (The `digits_but_not_number` branch asks for a single-quoted
    scalar; it cannot change the bytes of a text that holds a line break, which is every
    text this module is given, and no other text here is digit-shaped.)"""
    return Scalar(value, LITERAL if '\n' in value else ANY)


def int_scalar(value):
    """`Serializer::serialize_i64` and its siblings."""
    return Scalar(str(value), PLAIN)
