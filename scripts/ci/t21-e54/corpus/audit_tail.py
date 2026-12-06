#!/usr/bin/env python3
"""Source audit of the tail templates: every retained byte must be explained by public source.

    python3 -I audit_tail.py write <git-dir> <commit>   rebuild recipes/tail_sources.tsv and tail_template_sources.tsv
    python3 -I audit_tail.py check [<git-dir>]          verify the committed map (and, with a repository that
                                                        has the pinned commit, every cited site)

The tail documents (recipes/tail_templates.jsonl.xz) are templates: the text between numbered slots is
*retained*, so it is the part that must be public. A negative scan for known private strings cannot show
that; this audit is positive. It splits every template into lines, a line into its key and value, and a
value into fragments at the slots. Each fragment is then explained by exactly one rule:

  structure   only punctuation and white space (no letter and no digit)
  pair        the whole value of a `key: <digits>` line: the same key and the same number stand together on
              one line of a source file of the pinned commit (`retry_base_delay_ms` ... `100`); a number
              no source line pairs with its key (a measured run time, a counter of a captured run) is
              never retained, whatever its width: it is a slot (N)
  verbatim    the fragment occurs word-bounded in a source file of the pinned commit
  composed    the fragment is a concatenation of word-bounded verbatim pieces, each at least 4 characters
              and not made of digits, and runs of at most 3 digits (a counter such as the 13 in a
              `worker-{i}` format string); the pieces name where the test or serializer builds the text
  assembled   a composed fragment whose pieces come from three or more different files (listed apart so a
              reviewer reads them; most are JSON serializer output or a prompt line built from helpers)
  stamp       an ISO instant that equals a literal ISO instant of the sources plus whole seconds
  repeat      a unit repeated back to back (filler); the unit is explained by one of the rules above

A fragment no rule explains is reported and the audit fails. Cited sites are (path, line) in blobs of the
pinned commit; `tail_source_pins.tsv` pins each cited path to its git blob id, so the evidence cannot move.
Output is deterministic: the first occurrence in path order wins.
"""
import datetime
import json
import lzma
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RECIPES = HERE / 'recipes'
SOURCES = RECIPES / 'tail_sources.tsv'
PER_TEMPLATE = RECIPES / 'tail_template_sources.tsv'
PINS = RECIPES / 'tail_source_pins.tsv'
SLOT = re.compile(r'\x1f\d+\x1f')
JSON_LINE = re.compile(r'^"([^"\\]+)":(?: (.*?))?,?$')
EPOCH = re.compile(r'(?<![\w.])(\d{1,3}(?:_\d{3}){2,}|\d{10,13})(?![\w.])')
KEY_VALUE = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*):(?: (.*))?$')
ISO = re.compile(r'^(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d+))?Z$')
ISO_ANY = re.compile(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z')
ALNUM = re.compile(r'[A-Za-z0-9]')
PAIR = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*): (\d+)$')
# Text of tools the tests run, not of this repository: pinned upstream file, tag and the exact text.
EXTERNAL = {
    'Automatic merge failed; fix conflicts and then commit the result.':
        'git/git v2.45.2 builtin/merge.c:966 ("Automatic merge failed; " "fix conflicts and then commit the result.\\n")',
    'Auto-merging ': 'git/git v2.45.2 merge-ort.c:2189 (_("Auto-merging %s"))',
}
EXCLUDED = ('scripts/ci/t21-e54/',)
MAX_SOURCE = 2_000_000


def templates():
    data = lzma.decompress((RECIPES / 'tail_templates.jsonl.xz').read_bytes()).decode('utf-8')
    return [json.loads(line)['t'] for line in data.split('\n')[:-1]]


def unquote(value):
    if len(value) >= 2 and value[0] == value[-1] == "'":
        return value[1:-1].replace("''", "'")
    return value


def unquote_json(value):
    if len(value) >= 2 and value[0] == value[-1] == '"':
        return value[1:-1]
    return value


def collapse(text):
    """A unit repeated back to back sixteen or more times is one unit (filler such as `xxxx...`)."""
    return re.sub(r'(.{1,40}?)\1{15,}', r'\1', text, flags=re.S)


def atoms(template):
    """The retained fragments of one template, in order, without duplicates."""
    out = []
    for line in template.split('\n'):
        text = line.lstrip(' ')
        if text.startswith('- '):
            text = text[2:]
        match = KEY_VALUE.match(text)
        if match:
            parts = [match.group(1)] + ([unquote(match.group(2))] if match.group(2) else [])
        else:
            match = JSON_LINE.match(text)
            parts = [match.group(1)] + ([unquote_json(match.group(2))] if match.group(2) else []) if match else [text]
        if len(parts) == 2 and parts[1].isascii() and parts[1].isdigit():
            # a plain number is audited together with its key, never alone: "105" is in some source file
            # whatever it stands for
            out.append(parts[0])
            out.append(f'{parts[0]}: {parts[1]}')
            continue
        for part in parts:
            for fragment in SLOT.split(part):
                if fragment:
                    out.append(collapse(fragment))
    return list(dict.fromkeys(out))


class Sources:
    def __init__(self, texts):
        self.paths = sorted(texts)
        self.texts = texts
        self.joined = '\0'.join(texts[path] for path in self.paths)
        self._cache = {}
        self._iso = None

    def find(self, piece, bounded=True):
        """(path, line) of the first occurrence of `piece` that is word-bounded, or None."""
        key = (piece, bounded)
        if key not in self._cache:
            self._cache[key] = self._find(piece, bounded)
        return self._cache[key]

    def _find(self, piece, bounded):
        # A JSON fragment appears in Rust source with its quotes escaped.
        for form in dict.fromkeys((piece, piece.replace('"', '\\"'))):
            site = self._find_form(form, bounded)
            if site:
                return site
        return None

    def _find_form(self, piece, bounded):
        lead = bounded and ALNUM.match(piece[0]) is not None
        trail = bounded and ALNUM.match(piece[-1]) is not None
        for path in self.paths:
            text = self.texts[path]
            at = text.find(piece)
            while at >= 0:
                end = at + len(piece)
                if not (lead and at > 0 and (text[at - 1].isalnum())) \
                        and not (trail and end < len(text) and text[end].isalnum()):
                    return path, text.count('\n', 0, at) + 1
                at = text.find(piece, at + 1)
        return None

    def find_pair(self, key, number):
        """(path, line, text) of the first source line on which `key` is followed, with nothing but quotes,
        brackets, `:` `=` white space or `json!(` between, by `number` (`_` digit grouping and an integer type
        suffix allowed), or None."""
        cache_key = ('pair', key, number)
        if cache_key not in self._cache:
            pattern = pair_pattern(key, number)
            found = None
            for path in self.paths:
                match = pattern.search(self.texts[path])
                if match:
                    found = (path, self.texts[path].count('\n', 0, match.start()) + 1, match.group(0))
                    break
            self._cache[cache_key] = found
        return self._cache[cache_key]

    def longest(self, text, start):
        """Length of the longest prefix of text[start:] that occurs anywhere in the sources."""
        if text[start] not in self.joined:
            return 0
        low, high = 1, len(text) - start
        while low < high:
            middle = (low + high + 1) // 2
            if text[start:start + middle] in self.joined:
                low = middle
            else:
                high = middle - 1
        return low

    def iso_literals(self):
        """ISO instants of the sources, and integer epoch literals (seconds or milliseconds) as ISO text."""
        if self._iso is None:
            found = {}
            for path in self.paths:
                text = self.texts[path]
                for match in ISO_ANY.finditer(text):
                    found.setdefault(match.group(0), (path, text.count('\n', 0, match.start()) + 1, match.group(0)))
                for match in EPOCH.finditer(text):
                    literal = epoch_to_iso(match.group(1))
                    if literal:
                        found.setdefault(literal, (path, text.count('\n', 0, match.start()) + 1, match.group(1)))
            self._iso = found
        return self._iso


PAIR_GAP = r'(?:["\'\\\])\[ \t:=(]|json!\(|Some\()'


def pair_pattern(key, number):
    digits = '_?'.join(re.escape(digit) for digit in number)
    return re.compile(r'(?<![A-Za-z0-9_])' + re.escape(key) + r'(?![A-Za-z0-9_])' + PAIR_GAP + r'{1,8}(?<![A-Za-z0-9_.])'
                      + digits + r'(?:_?[iu](?:8|16|32|64|size))?(?![A-Za-z0-9_.])')


def epoch_to_iso(text):
    """ISO text of an integer epoch literal (seconds or milliseconds, `_` allowed), or None when out of range."""
    value = int(text.replace('_', ''))
    millis = value if value >= 10 ** 12 else value * 1000
    if not 10 ** 12 <= millis < 4 * 10 ** 12:
        return None
    when = datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=millis)
    return when.strftime('%Y-%m-%dT%H:%M:%S') + f'.{millis % 1000:03d}Z'


def instant(text):
    match = ISO.match(text)
    if not match:
        return None
    year, month, day, hour, minute, second, fraction = match.groups()
    try:
        when = datetime.datetime(int(year), int(month), int(day), int(hour), int(minute), int(second))
    except ValueError:
        return None
    return when, fraction or ''


def explain_stamp(sources, fragment):
    got = instant(fragment)
    if got is None:
        return None
    when, fraction = got
    best = None
    for literal, site in sources.iso_literals().items():
        base = instant(literal)
        if base is None or base[1] != fraction:
            continue
        seconds = (when - base[0]).total_seconds()
        if 0 <= seconds <= 3600 and (best is None or seconds < best[0]):
            best = (seconds, literal, site)
    if best is None:
        return None
    seconds, literal, site = best
    return [[literal, site[0], site[1], int(seconds), site[2]]]


def explain_composed(sources, fragment, gaps=False):
    """Fewest pieces. A piece is a word-bounded verbatim source substring of at least 4 characters, or a
    whole alphanumeric token of the fragment that is word-bounded in the sources, or a run of
    punctuation; a run of up to 3 digits is free. With `gaps`, characters no piece explains are allowed
    (fewest first) and come back as pieces whose site is the string 'gap'."""
    size = len(fragment)
    best = [None] * (size + 1)
    best[0] = (0, [])

    def offer(end, gap, pieces):
        if best[end] is None or (gap, len(pieces)) < (best[end][0], len(best[end][1])):
            best[end] = (gap, pieces)

    for start in range(size):
        if best[start] is None:
            continue
        gap, base = best[start]
        head = fragment[start]
        for text, origin in EXTERNAL.items():
            if fragment.startswith(text, start):
                offer(start + len(text), gap, base + [[text, 'external:' + origin, 0]])
        if not (head.isalnum() and head.isascii()):
            end = start
            while end < size and not (fragment[end].isalnum() and fragment[end].isascii()):
                end += 1
            offer(end, gap, base + [[fragment[start:end], None, 0]])
            continue
        run = re.match(r'\d{1,3}(?!\d)', fragment[start:])
        if run:
            offer(start + run.end(), gap, base + [[run.group(0), None, 0]])
        token_end = start
        while token_end < size and fragment[token_end].isalnum() and fragment[token_end].isascii():
            token_end += 1
        token_start_ok = start == 0 or not fragment[start - 1].isalnum()
        stop = start + sources.longest(fragment, start)
        while stop > start:
            piece = fragment[start:stop]
            whole_token = token_start_ok and stop == token_end
            if (stop - start >= 4 or whole_token) and not piece.isdigit():
                site = sources.find(piece)
                if site:
                    offer(stop, gap, base + [[piece, site[0], site[1]]])
                    break
            stop -= 1
        if gaps:
            offer(start + 1, gap + 1, base + [[head, 'gap', 0]])
    return None if best[size] is None else best[size][1]


def explain(sources, fragment):
    if not ALNUM.search(fragment):
        return 'structure', []
    pair = PAIR.match(fragment)
    if pair:
        site = sources.find_pair(pair.group(1), pair.group(2))
        return ('pair', [[site[2], site[0], site[1]]]) if site else (None, [])
    if fragment.isdigit() and len(fragment) <= 3:
        return None, []
    site = sources.find(fragment)
    if site:
        return 'verbatim', [[fragment, site[0], site[1]]]
    pieces = explain_stamp(sources, fragment)
    if pieces:
        return 'stamp', pieces
    pieces = explain_composed(sources, fragment)
    if pieces and any(piece[1] for piece in pieces):
        files = {piece[1] for piece in pieces if piece[1]}
        return ('assembled' if len(files) >= 3 else 'composed'), pieces
    return None, []


def load_sources(git_dir, commit):
    listing = subprocess.run(['git', '-C', str(git_dir), 'ls-tree', '-r', '-z', '--long', commit],
                             check=True, capture_output=True).stdout.split(b'\0')
    entries = []
    for entry in listing:
        if not entry:
            continue
        meta, path = entry.split(b'\t', 1)
        mode, kind, oid, size = meta.split()
        path = path.decode('utf-8')
        if kind == b'blob' and mode != b'120000' and int(size) <= MAX_SOURCE and not path.startswith(EXCLUDED):
            entries.append((path, oid.decode()))
    texts, oids = {}, {}
    batch = subprocess.Popen(['git', '-C', str(git_dir), 'cat-file', '--batch'], stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE)
    for path, oid in entries:
        batch.stdin.write((oid + '\n').encode())
        batch.stdin.flush()
        header = batch.stdout.readline().split()
        data = batch.stdout.read(int(header[2]))
        batch.stdout.read(1)
        try:
            texts[path] = data.decode('utf-8')
            oids[path] = oid
        except UnicodeDecodeError:
            continue
    batch.stdin.close()
    batch.wait()
    return Sources(texts), oids


def audit(sources):
    table, failures = {}, []
    all_templates = templates()
    for index, template in enumerate(all_templates):
        for fragment in atoms(template):
            if fragment in table:
                continue
            rule, pieces = explain(sources, fragment)
            if rule is None:
                failures.append((index, fragment))
            else:
                table[fragment] = (rule, pieces)
    return all_templates, table, failures


def write(git_dir, commit):
    sources, oids = load_sources(git_dir, commit)
    all_templates, table, failures = audit(sources)
    if failures:
        for index, fragment in failures[:50]:
            print(f'UNEXPLAINED template {index}: {fragment!r}', file=sys.stderr)
        sys.exit(f'{len(failures)} retained fragments have no public source')
    order = sorted(table)
    ident = {fragment: number for number, fragment in enumerate(order)}
    rows = [f'{ident[f]}\t{table[f][0]}\t{json.dumps(f, ensure_ascii=False)}\t'
            f'{json.dumps(table[f][1], ensure_ascii=False, separators=(",", ":"))}\n' for f in order]
    SOURCES.write_text(''.join(rows), encoding='utf-8')
    PER_TEMPLATE.write_text(''.join(
        f'{index}\t{",".join(str(ident[f]) for f in atoms(template))}\n' for index, template in enumerate(all_templates)),
        encoding='utf-8')
    cited = sorted({piece[1] for _, pieces in table.values() for piece in pieces
                    if piece[1] and not piece[1].startswith('external:')})
    PINS.write_text(f'# commit {commit}\n' + ''.join(f'{path}\t{oids[path]}\n' for path in cited), encoding='utf-8')
    print(f'{len(order)} fragments, {len(all_templates)} templates, {len(cited)} cited source files')


def read_map():
    table = {}
    for line in SOURCES.read_text(encoding='utf-8').split('\n')[:-1]:
        number, rule, fragment, pieces = line.split('\t')
        table[json.loads(fragment)] = (int(number), rule, json.loads(pieces))
    return table


def read_pins():
    lines = PINS.read_text(encoding='utf-8').split('\n')[:-1]
    commit = lines[0].removeprefix('# commit ')
    return commit, dict(line.split('\t') for line in lines[1:])


def check(git_dir=None):
    """Return a list of problems; empty means the committed map explains every retained fragment."""
    problems = []
    table = read_map()
    numbers = {entry[0]: fragment for fragment, entry in table.items()}
    commit, pins = read_pins()
    all_templates = templates()
    per_template = [line.split('\t') for line in PER_TEMPLATE.read_text(encoding='utf-8').split('\n')[:-1]]
    if len(per_template) != len(all_templates):
        problems.append('per-template map does not cover every template')
    for index, template in enumerate(all_templates):
        want = ','.join(str(table[f][0]) if f in table else '?' for f in atoms(template))
        if '?' in want:
            problems.append(f'template {index}: a retained fragment is not in the source map')
        elif index < len(per_template) and per_template[index] != [str(index), want]:
            problems.append(f'template {index}: per-template source map differs')
    for fragment, (_, rule, pieces) in table.items():
        if rule != 'pair' and (PAIR.match(fragment) or (fragment.isdigit() and len(fragment) <= 3)):
            problems.append(f'{fragment!r} is a plain number and only the pair rule can explain it')
            continue
        if rule == 'structure':
            if ALNUM.search(fragment):
                problems.append(f'structure rule on {fragment!r}')
            continue
        if rule == 'pair':
            pair = PAIR.match(fragment)
            if not pair or len(pieces) != 1 or not pair_pattern(pair.group(1), pair.group(2)).fullmatch(pieces[0][0]):
                problems.append(f'pair {fragment!r} is not a key and number of one source line')
            elif pieces[0][1] not in pins:
                problems.append(f'cited path {pieces[0][1]} has no pin')
            continue
        if rule == 'stamp':
            if len(pieces) != 1 or explain_stamp_check(fragment, pieces[0]) is False:
                problems.append(f'stamp {fragment!r} is not its cited literal plus whole seconds')
            continue
        rebuilt = ''.join(piece[0] for piece in pieces)
        if rule == 'verbatim' and rebuilt != fragment:
            problems.append(f'verbatim {fragment!r} differs from its piece')
        if rule in ('composed', 'assembled') and rebuilt != fragment:
            problems.append(f'composed {fragment!r} differs from its pieces')
        for piece in pieces:
            if piece[1] is None:
                if ALNUM.search(piece[0]) and not (piece[0].isdigit() and len(piece[0]) <= 3):
                    problems.append(f'uncited non-counter piece {piece[0]!r}')
            elif piece[1].startswith('external:'):
                if EXTERNAL.get(piece[0]) != piece[1].removeprefix('external:'):
                    problems.append(f'unknown external piece {piece[0]!r}')
            elif piece[1] not in pins:
                problems.append(f'cited path {piece[1]} has no pin')
    if git_dir is not None:
        problems += check_sites(git_dir, commit, pins, table)
    return problems


def explain_stamp_check(fragment, piece):
    got, base = instant(fragment), instant(piece[0])
    if got is None or base is None or got[1] != base[1] or len(piece) != 5:
        return False
    if piece[4] != piece[0] and epoch_to_iso(piece[4]) != piece[0]:
        return False
    return (got[0] - base[0]).total_seconds() == piece[3] and 0 <= piece[3] <= 3600


def check_sites(git_dir, commit, pins, table):
    problems = []
    probe = subprocess.run(['git', '-C', str(git_dir), 'cat-file', '-e', commit + '^{commit}'], capture_output=True)
    if probe.returncode != 0:
        return [f'pinned commit {commit} is not in {git_dir}']
    blobs = {}
    for path, oid in pins.items():
        got = subprocess.run(['git', '-C', str(git_dir), 'rev-parse', f'{commit}:{path}'], capture_output=True, text=True)
        if got.stdout.strip() != oid:
            problems.append(f'{path}: pinned blob {oid} is not the blob of {commit}')
            continue
        blobs[path] = subprocess.run(['git', '-C', str(git_dir), 'cat-file', 'blob', oid], check=True,
                                     capture_output=True).stdout.decode('utf-8')
    for fragment, (_, rule, pieces) in table.items():
        for piece in pieces:
            if piece[1] is None or piece[1].startswith('external:') or piece[1] not in blobs:
                continue
            lines = blobs[piece[1]].split('\n')
            first = (piece[4] if rule == 'stamp' else piece[0]).split('\n')[0]
            forms = (first, first.replace('"', '\\"'))
            if piece[2] < 1 or piece[2] > len(lines) or not any(form in lines[piece[2] - 1] for form in forms):
                problems.append(f'{piece[1]}:{piece[2]} does not contain {first!r}')
    return problems


if __name__ == '__main__':
    if len(sys.argv) == 4 and sys.argv[1] == 'write':
        write(sys.argv[2], sys.argv[3])
    elif sys.argv[1:2] == ['check'] and len(sys.argv) <= 3:
        found = check(sys.argv[2] if len(sys.argv) == 3 else None)
        for problem in found[:50]:
            print(problem, file=sys.stderr)
        sys.exit(1 if found else 0)
    else:
        sys.exit(__doc__)
