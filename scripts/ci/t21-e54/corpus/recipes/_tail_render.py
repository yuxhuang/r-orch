"""Deterministic rendering of engine-fixture templates (shared by the tail recipe and its tests).

A template is a document text in which every machine-specific, clock-derived or random token of the
original test fixture was replaced by U+001F <slot> U+001F. A slot is "<kind>:<shape>":

  I  random identifier body   shape = one class letter per character (U upper, l lower, d digit, - _ literal)
  R  random file-name part    same shape rules (".tmpAbC123" keeps its dot and length)
  P  absolute path            same shape rules; "/" "." "-" "_" are kept, so depth and length are kept
  U  uuid                     shape = "xxxxxxxx-xxxx-..." (x = lower hex)
  N  digit run                shape = "ddddd"; the first digit is never 0 (a loopback port, a process id,
                              a measured run time)
  T  clock timestamp          shape = "<rank>:<fraction digits>" (rank keeps the order of a document's stamps)

Every character of a rendered token is a function of (seed, slot) only, so equal slots inside one
document stay equal, and a document is a pure function of (template, seed). Rendered tokens have the
same length and character classes as the token they stand for; nothing of the original token is kept.
"""
import hashlib
import datetime

_UPPER = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
_LOWER = 'abcdefghijklmnopqrstuvwxyz'
_DIGIT = '0123456789'
_HEX = '0123456789abcdef'
SEP = '\x1f'


def _stream(seed, slot):
    counter = 0
    while True:
        block = hashlib.sha256(f'{seed}/{slot}/{counter}'.encode()).digest()
        yield from block
        counter += 1


def _shape(shape, seed, slot):
    out = []
    bits = _stream(seed, slot)
    for ch in shape:
        b = next(bits)
        if ch == 'U':
            out.append(_UPPER[b % 26])
        elif ch == 'l':
            out.append(_LOWER[b % 26])
        elif ch == 'd':
            out.append(_DIGIT[b % 10])
        elif ch == 'x':
            out.append(_HEX[b % 16])
        else:
            out.append(ch)
    return ''.join(out)


def token(slot_text, seed, slot):
    kind, shape = slot_text.split(':', 1)
    if kind in ('I', 'R', 'P', 'U'):
        return _shape(shape, seed, slot)
    if kind == 'N':
        digits = _shape(shape, seed, slot)
        return str(1 + int(digits[0]) % 9) + digits[1:]
    if kind == 'T':
        rank, frac = shape.split(':')
        n = int.from_bytes(hashlib.sha256(f'{seed}/ts'.encode()).digest()[:4], 'big')
        when = datetime.datetime(2025, 1, 1) + datetime.timedelta(seconds=n % 20_000_000 + int(rank) * 60)
        text = when.strftime('%Y-%m-%dT%H:%M:%S')
        if int(frac):
            text += '.' + str((n >> 3) % 10 ** int(frac)).zfill(int(frac))
        return text + 'Z'
    raise ValueError(f'unknown slot kind {kind}')


def render(template, slots, seed):
    parts = template.split(SEP)
    out = [parts[0]]
    for i in range(1, len(parts), 2):
        out.append(token(slots[int(parts[i])], seed, int(parts[i])))
        out.append(parts[i + 1])
    return ''.join(out).encode('utf-8')
