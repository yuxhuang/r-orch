"""The repository's own YAML writer, for the task files the E48 corpus feeds back to the readers.

Port of the public Rust below (git blob ids in `../rust_source_pins.tsv`, rows `_e48_writer`):
  crates/orch-infra/src/storage/fs_utils.rs
    write_yaml / write_yaml_with_mode   -> write_yaml_task
      (= quote_ambiguous_scalars(serde_yaml_ng::to_string(value)); the atomic write that
       follows only puts those bytes on disk, and the test reads them straight back)
    quote_ambiguous_scalars             -> quote_ambiguous_scalars
    rewrite_value_scalar                -> _rewrite_value_scalar
    find_value_start                    -> _find_value_start
    is_plain_scalar                     -> _is_plain_scalar
    is_yaml11_timestamp                 -> is_yaml11_timestamp
  crates/orch-domain/src/task.rs
    struct Task (field order = emission order, with serde's skip rules)
                                        -> TASK_DEFAULTS

`serde_yaml_ng::to_string` itself is `_e48_libyaml.to_string`.
"""

import _e48_libyaml as libyaml

# `task_with()` of crates/orch-infra/tests/e48_line_separators.rs, in `struct Task` order.
# Every field it leaves `None` carries `skip_serializing_if = "Option::is_none"`, so the
# writer emits none of them; `labels` and `depends_on` are plain `Vec`s and are emitted
# even when empty.
TASK_DEFAULTS = {
    'id': 'tsk_a',
    'title': '',
    'description': '',
    'status': 'todo',
    'priority': 2,
    'labels': (),
    'depends_on': (),
    'created_at': '2025-01-01T00:00:00.000Z',
    'updated_at': '2025-01-01T00:00:00.000Z',
    'attempts': 0,
    'max_attempts': 3,
}

_STRING_FIELDS = ('id', 'title', 'description', 'status', 'created_at', 'updated_at')
_INT_FIELDS = ('priority', 'attempts', 'max_attempts')


def write_yaml_task(**fields):
    """The bytes `write_yaml(path, &Task { .. })` leaves in the file.

    Keywords are the `TASK_DEFAULTS` field names; `labels` and `depends_on` have to stay
    empty, which is all the writer tests of E47 and E48 ask for.
    """
    unknown = sorted(set(fields) - set(TASK_DEFAULTS))
    if unknown:
        raise KeyError('not a Task field: ' + ', '.join(unknown))
    values = dict(TASK_DEFAULTS, **fields)
    items = []
    for name in TASK_DEFAULTS:
        value = values[name]
        if name in _STRING_FIELDS:
            items.append((name, libyaml.string_scalar(value)))
        elif name in _INT_FIELDS:
            items.append((name, libyaml.int_scalar(value)))
        else:
            if value:
                raise ValueError(f'{name} must be empty: the writer port emits `[]` only')
            items.append((name, libyaml.EMPTY_FLOW_SEQUENCE))
    return quote_ambiguous_scalars(libyaml.to_string(items)).encode()


def quote_ambiguous_scalars(yaml):
    """Single-quote every plain value-position scalar a YAML 1.1 reader would read as a
    timestamp. Block scalars are skipped: the header's indentation says what belongs to one."""
    out = []
    block_indent = None
    for line in _split_inclusive(yaml):
        body = line[:-1] if line.endswith('\n') else line
        newline = '\n' if line.endswith('\n') else ''
        indent = len(body) - len(body.lstrip())

        if block_indent is not None:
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


def _split_inclusive(text):
    """`str::split_inclusive('\\n')`: the trailing separator stays on its line, and an
    empty string has no lines at all."""
    if not text:
        return []
    lines = text.split('\n')
    if lines[-1] == '':
        lines.pop()
        return [line + '\n' for line in lines]
    return [line + '\n' for line in lines[:-1]] + [lines[-1]]


def _rewrite_value_scalar(body):
    """`(rewritten_line_or_None, is_block_header)`."""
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
    return f"{body[:value_start]}'{value}'{trailing}", False


def _find_value_start(body):
    """The index at which a line's value begins: after the `: ` of a mapping entry or the
    `- ` of a bare sequence item. `None` for a line that holds no scalar value.

    Indexes are of the Rust string's bytes; every character this sees in a key, an
    indicator or a quote is ASCII, and the port only ever slices the line at one of them,
    so character indexes stand in for them.
    """
    indent = len(body) - len(body.lstrip())
    if indent == len(body):
        return None

    i = indent
    sequence_value_start = None
    if body[i] == '-':
        nxt = body[i + 1] if i + 1 < len(body) else None
        if nxt == ' ':
            i += 2
            sequence_value_start = i
        elif nxt is None:
            return None

    quote = None
    j = i
    while j < len(body):
        c = body[j]
        if quote is not None:
            if c == quote:
                quote = None
        elif c in ('\'', '"'):
            quote = c
        elif c == ':' and body[j + 1:j + 2] == ' ':
            return j + 2
        j += 1

    return sequence_value_start


def _is_plain_scalar(value):
    return bool(value) and value[0] not in '\'"[{|>&*!#'


def is_yaml11_timestamp(value):
    """The YAML 1.1 timestamp and date grammars:

        date:      ^\\d{4}-\\d{2}-\\d{2}$
        timestamp: ^\\d{4}-\\d{1,2}-\\d{1,2}(?:[Tt]|[ \\t]+)\\d{1,2}:\\d{2}:\\d{2}(?:\\.\\d*)?
                   (?:[ \\t]*(?:Z|[-+]\\d{1,2}(?::\\d{2})?))?$
    """
    b = value
    n = len(b)

    def digit(i):
        return i < n and b[i].isdigit() and b[i].isascii()

    def at(i):
        return b[i] if i < n else None

    if not (digit(0) and digit(1) and digit(2) and digit(3)) or at(4) != '-':
        return False
    i = 5

    def take_1_or_2(i):
        """`(ok, i)`."""
        if not digit(i):
            return False, i
        i += 1
        if digit(i):
            i += 1
        return True, i

    ok, i = take_1_or_2(i)
    if not ok or at(i) != '-':
        return False
    i += 1
    ok, i = take_1_or_2(i)
    if not ok:
        return False

    # The date-only form must end here, and it requires a 2-digit month and day.
    if i == n:
        return n == 10

    if b[i] in ('T', 't'):
        i += 1
    elif b[i] in (' ', '\t'):
        while at(i) in (' ', '\t'):
            i += 1
    else:
        return False

    ok, i = take_1_or_2(i)
    if not ok or at(i) != ':':
        return False
    i += 1
    if not (digit(i) and digit(i + 1)):
        return False
    i += 2
    if at(i) != ':':
        return False
    i += 1
    if not (digit(i) and digit(i + 1)):
        return False
    i += 2

    if at(i) == '.':
        i += 1
        while digit(i):
            i += 1

    while at(i) in (' ', '\t'):
        i += 1
    if i == n:
        return True
    if b[i] == 'Z':
        i += 1
    elif b[i] in ('-', '+'):
        i += 1
        ok, i = take_1_or_2(i)
        if not ok:
            return False
        if at(i) == ':':
            i += 1
            if not (digit(i) and digit(i + 1)):
                return False
            i += 2
    else:
        return False
    return i == n
