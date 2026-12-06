#!/usr/bin/env python3
"""Tests of the synthetic E54 corpus generator and its negative controls.

python3 -I scripts/ci/t21-e54/corpus/test_corpus.py

Needs the draft helpers' verify.py next to this directory (scripts/ci/t21-e54/verify.py), or its path in
E54_VERIFY. The generated package is checked against corpus/contract.delta.json (the pinned digests that
replace contract.json's three file digests once the synthetic package is accepted), by running the exact
validator with those digests substituted.
"""
import hashlib
import importlib.util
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
sys.path.insert(0, str(HERE / 'recipes'))
sys.path.insert(0, str(HERE))
import _tail_render  # noqa: E402
import audit_tail  # noqa: E402

VERIFY = Path(os.environ.get('E54_VERIFY', HERE.parent / 'verify.py'))
DELTA = json.loads((HERE / 'contract.delta.json').read_text())
PRIVATE = re.compile(rb'/(?:home|data|Users|private|tmp|mnt|srv)/|yuxhuang|orch-harness')


def load_verify():
    if not VERIFY.exists():
        raise unittest.SkipTest(f'validator not found at {VERIFY}')
    spec = importlib.util.spec_from_file_location('e54_verify', VERIFY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.CONTRACT = module.CONTRACT | {'files': DELTA['files']}
    return module


def generate(out):
    subprocess.run([sys.executable, '-I', str(HERE / 'generate.py'), str(out)], check=True,
                   stdout=subprocess.DEVNULL)


def ordinary_file(source, target):
    """`target` as a regular file with the bytes of `source`: a hard link, or a copy across file systems.

    The validator refuses a symbolic link as a blob, so a package built to fail for another reason must not
    contain one.
    """
    try:
        os.link(source, target)
    except OSError:
        shutil.copyfile(source, target)


def overlay(source, target, **changes):
    """A package that shares every file of `source` except the named replacements (path -> bytes).

    Blobs are ordinary files (never symbolic links); a replacement unlinks first, so a hard-linked original is
    never written through.
    """
    target.mkdir()
    (target / 'blobs').mkdir()
    for path in (source / 'blobs').iterdir():
        ordinary_file(path, target / 'blobs' / path.name)
    for name in ('plan.tsv', 'plan-importer.tsv', 'expected-rows.tsv'):
        (target / name).symlink_to(source / name)
    for name, data in changes.items():
        path = target / name
        if path.is_symlink() or path.exists():
            path.unlink()
        if data is not None:
            path.write_bytes(data)
    return target


class Package(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.verify = load_verify()
        cls.scratch = tempfile.TemporaryDirectory()
        cls.root = Path(cls.scratch.name) / 'package'
        generate(cls.root)

    @classmethod
    def tearDownClass(cls):
        cls.scratch.cleanup()

    def test_generated_files_match_the_proposed_contract_digests(self):
        digests = {n: hashlib.sha256((self.root / n).read_bytes()).hexdigest() for n in DELTA['files']}
        self.assertEqual(digests, DELTA['files'])

    def test_the_exact_validator_accepts_the_package(self):
        expected = self.verify.package(self.root)
        self.assertEqual(len(expected), 601976)

    def test_generation_is_deterministic(self):
        with tempfile.TemporaryDirectory() as directory:
            second = Path(directory) / 'again'
            generate(second)
            for name in DELTA['files']:
                self.assertEqual((second / name).read_bytes(), (self.root / name).read_bytes(), name)
            self.assertEqual(sorted(p.name for p in (second / 'blobs').iterdir()),
                             sorted(p.name for p in (self.root / 'blobs').iterdir()))

    def test_generation_refuses_a_non_empty_output_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, 'leftover').write_text('x')
            result = subprocess.run([sys.executable, '-I', str(HERE / 'generate.py'), directory],
                                    capture_output=True)
            self.assertNotEqual(result.returncode, 0)

    def test_no_machine_path_user_or_host_name_is_in_the_package(self):
        for path in [*(self.root / 'blobs').iterdir(), self.root / 'plan.tsv',
                     self.root / 'plan-importer.tsv', self.root / 'expected-rows.tsv']:
            self.assertIsNone(PRIVATE.search(path.read_bytes()), path.name)

    def test_no_machine_path_user_or_host_name_is_in_the_sources(self):
        for path in HERE.rglob('*'):
            if path.is_file() and path.suffix in {'.py', '.tsv', '.md', '.json'} \
                    and 'fixtures' not in path.parts and path.name != 'test_corpus.py':
                self.assertIsNone(PRIVATE.search(path.read_bytes()), str(path))

    # -- negative controls on the real package -------------------------------------------------

    def keyed(self):
        return self.verify.package(self.root)

    def test_a_missing_result_row_fails(self):
        expected = self.keyed()
        actual = dict(expected)
        del actual[next(iter(actual))]
        self.assertEqual(self.verify.compare(expected, actual)['classes'], {'missing': 1})

    def test_a_duplicated_result_row_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            rows = (self.root / 'expected-rows.tsv').read_text(encoding='utf-8').split('\n')[:2]
            path = Path(directory) / 'results.tsv'
            path.write_text(rows[0] + '\n' + rows[0] + '\n', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'duplicate'):
                self.verify.read_rows(path, 8)

    def test_a_changed_accepted_value_fails(self):
        expected = self.keyed()
        key = next(k for k, v in expected.items() if v[0] == 'accept' and v[4] != '-')
        actual = {k: list(v) for k, v in expected.items()}
        actual[key][4] = '0' * 64
        self.assertEqual(self.verify.compare(expected, actual)['classes'], {'value': 1})

    def test_a_changed_diagnostic_fails(self):
        expected = self.keyed()
        key = next(k for k, v in expected.items() if v[0] == 'refuse' and v[5])
        actual = {k: list(v) for k, v in expected.items()}
        actual[key][5] += ' changed'
        self.assertEqual(self.verify.compare(expected, actual)['classes'], {'diagnostic': 1})

    def test_a_changed_admission_fails(self):
        expected = self.keyed()
        key = next(k for k, v in expected.items() if v[0] == 'accept')
        actual = {k: list(v) for k, v in expected.items()}
        actual[key][0] = 'refuse'
        self.assertEqual(self.verify.compare(expected, actual)['classes'], {'admission': 1})

    def test_a_corrupt_blob_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            victim = sorted((self.root / 'blobs').iterdir())[0]
            package = overlay(self.root, Path(directory) / 'p')
            (package / 'blobs' / victim.name).unlink()
            (package / 'blobs' / victim.name).write_bytes(victim.read_bytes() + b'x')
            with self.assertRaisesRegex(ValueError, 'blob content mismatch'):
                self.verify.package(package)
        self.assertEqual(victim.read_bytes(), (self.root / 'blobs' / victim.name).read_bytes())

    def test_an_unmodified_overlay_is_accepted_so_a_failure_above_is_the_corruption(self):
        with tempfile.TemporaryDirectory() as directory:
            package = overlay(self.root, Path(directory) / 'p')
            self.assertEqual(len(self.verify.package(package)), 601976)

    def test_a_blob_that_is_a_symbolic_link_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            victim = sorted((self.root / 'blobs').iterdir())[0]
            package = overlay(self.root, Path(directory) / 'p')
            (package / 'blobs' / victim.name).unlink()
            (package / 'blobs' / victim.name).symlink_to(victim)
            with self.assertRaisesRegex(ValueError, 'invalid blob file'):
                self.verify.package(package)

    def test_a_missing_blob_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            package = overlay(self.root, Path(directory) / 'p')
            (package / 'blobs' / sorted((self.root / 'blobs').iterdir())[0].name).unlink()
            with self.assertRaisesRegex(ValueError, 'blob coverage mismatch'):
                self.verify.package(package)

    def test_a_changed_expectation_fails_the_pinned_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            data = (self.root / 'expected-rows.tsv').read_bytes().replace(b'\taccept\t', b'\trefuse\t', 1)
            package = overlay(self.root, Path(directory) / 'p', **{'expected-rows.tsv': data})
            with self.assertRaisesRegex(ValueError, 'expected-rows.tsv: frozen contract digest mismatch'):
                self.verify.package(package)

    def test_a_dropped_plan_row_fails_the_pinned_digest(self):
        with tempfile.TemporaryDirectory() as directory:
            data = (self.root / 'plan.tsv').read_bytes().split(b'\n', 1)[1]
            package = overlay(self.root, Path(directory) / 'p', **{'plan.tsv': data})
            with self.assertRaisesRegex(ValueError, 'plan.tsv: frozen contract digest mismatch'):
                self.verify.package(package)


class TailSources(unittest.TestCase):
    """Every byte a tail template retains has a public source (audit_tail.py explains the rules)."""

    @staticmethod
    def sources(**files):
        return audit_tail.Sources({name.replace('__', '/'): text for name, text in files.items()})

    def test_the_committed_source_map_explains_every_retained_fragment_of_every_template(self):
        self.assertEqual(audit_tail.check(), [])

    def test_every_cited_site_is_in_the_pinned_public_commit(self):
        repository = Path(os.environ.get('E54_SOURCE_REPO', HERE.parents[3]))
        commit, _ = audit_tail.read_pins()
        probe = subprocess.run(['git', '-C', str(repository), 'cat-file', '-e', commit + '^{commit}'],
                               capture_output=True)
        if probe.returncode != 0:
            self.skipTest(f'pinned commit {commit} is not in {repository}; set E54_SOURCE_REPO to a full clone')
        self.assertEqual(audit_tail.check(repository), [])

    def test_a_runtime_random_identifier_has_no_public_source(self):
        sources = self.sources(a__rs='let id = "tsk_one"; let other = "tsk_".to_string();')
        self.assertEqual(audit_tail.explain(sources, 'tsk_KCFIUDE')[0], None)

    def test_a_process_id_in_a_message_has_no_public_source(self):
        sources = self.sources(a__rs='format!("collector lost; PID {pid} not signalled")')
        self.assertIsNone(audit_tail.explain(sources, 'collector lost; PID 655164 not signalled')[0])
        self.assertEqual(audit_tail.explain(sources, 'collector lost; PID 7 not signalled')[0], 'composed')

    def test_a_format_string_with_a_small_counter_is_explained_by_the_format_string(self):
        sources = self.sources(a__rs='let name = format!("worker-{i}");')
        rule, pieces = audit_tail.explain(sources, 'worker-13')
        self.assertEqual((rule, pieces[0][:2]), ('composed', ['worker-', 'a/rs']))

    def test_a_clock_stamp_is_explained_by_a_source_instant_plus_whole_seconds(self):
        sources = self.sources(a__rs='const NOW: &str = "2025-10-13T16:37:33.426Z";')
        self.assertEqual(audit_tail.explain(sources, '2025-10-13T16:37:38.426Z')[0], 'stamp')
        self.assertIsNone(audit_tail.explain(sources, '2025-10-13T16:37:38.427Z')[0])
        self.assertIsNone(audit_tail.explain(sources, '2025-10-13T18:37:33.426Z')[0])

    def test_an_epoch_literal_in_the_source_is_a_base_instant(self):
        sources = self.sources(a__rs='AtomicI64::new(1_760_000_000_000)')
        self.assertEqual(audit_tail.explain(sources, '2025-10-09T08:53:21.000Z')[0], 'stamp')

    def test_a_json_line_is_audited_by_key_and_value(self):
        self.assertEqual(audit_tail.atoms('    "stall_timeout_ms": 30000,'), ['stall_timeout_ms', 'stall_timeout_ms: 30000'])

    def test_a_slot_splits_a_value_so_only_the_retained_text_is_audited(self):
        self.assertEqual(audit_tail.atoms('assignee: agt_\x1f1\x1f@w1'), ['assignee', 'agt_', '@w1'])

    def test_filler_repeated_many_times_is_audited_as_one_unit(self):
        self.assertEqual(audit_tail.atoms('description: ' + 'ab' * 400), ['description', 'ab'])

    def test_a_short_repetition_is_not_collapsed(self):
        self.assertEqual(audit_tail.atoms('description: abab'), ['description', 'abab'])

    def test_a_plain_number_is_audited_with_its_key_and_never_alone(self):
        atoms = audit_tail.atoms('stats:\n  total_runs: 1\n  total_runtime_ms: 105\n')
        self.assertEqual(atoms, ['stats', 'total_runs', 'total_runs: 1', 'total_runtime_ms', 'total_runtime_ms: 105'])

    def test_a_measured_run_time_has_no_public_source_even_when_its_digits_and_its_key_are_in_the_sources(self):
        sources = self.sources(
            a__rs='let limit_ms = 105; let other = 5; assert_eq!(stats.total_runtime_ms, 0);\n'
                  '// total_runtime_ms: 5, other: 105',
            b__md='total_runtime_ms\nthe run took 105\n')
        self.assertEqual(audit_tail.explain(sources, 'total_runtime_ms: 105'), (None, []))

    def test_a_run_time_of_every_width_has_no_public_source(self):
        sources = self.sources(a__rs='let x = 85; let y = 798; let z = 9021;')
        for number in ('85', '798', '9021'):
            self.assertEqual(audit_tail.explain(sources, f'total_runtime_ms: {number}'), (None, []))

    def test_a_number_that_a_source_line_pairs_with_its_key_is_explained_by_that_line(self):
        sources = self.sources(a__rs='config["scheduling"]["retry_base_delay_ms"] = json!(100);\n'
                                     'let t = Agent { timeout_ms: Some(60_000) };\n"total_runtime_ms":0\n')
        self.assertEqual(audit_tail.explain(sources, 'retry_base_delay_ms: 100')[0], 'pair')
        self.assertEqual(audit_tail.explain(sources, 'timeout_ms: 60000')[0], 'pair')
        self.assertEqual(audit_tail.explain(sources, 'total_runtime_ms: 0')[0], 'pair')
        self.assertEqual(audit_tail.explain(sources, 'timeout_ms: 6000')[0], None)

    def test_a_bare_numeral_is_not_explained_by_its_digits_occurring_in_a_source(self):
        sources = self.sources(a__rs='let a = [1, 2]; let v = 105;')
        self.assertEqual(audit_tail.explain(sources, '2'), (None, []))
        self.assertEqual(audit_tail.explain(sources, '105'), (None, []))

    def test_a_template_that_retains_a_short_run_time_is_reported_by_the_audit(self):
        sources = self.sources(a__rs='fn f() { let ms = 105; }\nstruct Stats { total_runtime_ms: u64 }')
        original = audit_tail.templates
        try:
            audit_tail.templates = lambda: ['name: x\nstats:\n  total_runtime_ms: 105\n']
            _, _, failures = audit_tail.audit(sources)
        finally:
            audit_tail.templates = original
        self.assertIn((0, 'total_runtime_ms: 105'), failures)

    def test_no_template_retains_a_non_zero_run_time(self):
        retained = [(index, line.strip()) for index, template in enumerate(audit_tail.templates())
                    for line in template.split('\n') if re.match(r' *"?total_runtime_ms"?: *[1-9]', line)]
        self.assertEqual(retained, [])

    def test_a_plain_number_cannot_be_recorded_under_a_rule_that_needs_no_source(self):
        original = audit_tail.read_map
        try:
            def forged():
                table = original()
                number, _, pieces = table['total_runs: 1']
                table['total_runs: 1'] = (number, 'structure', pieces)
                return table
            audit_tail.read_map = forged
            self.assertTrue(any('only the pair rule' in p for p in audit_tail.check()))
        finally:
            audit_tail.read_map = original

    def test_a_template_with_a_fragment_missing_from_the_map_is_reported(self):
        original = audit_tail.read_map
        try:
            audit_tail.read_map = lambda: {k: v for k, v in original().items() if k != 'Terminal task'}
            self.assertTrue(any('not in the source map' in p for p in audit_tail.check()))
        finally:
            audit_tail.read_map = original

    def test_every_third_party_port_is_named_in_the_notices(self):
        notices = (HERE.parents[3] / 'THIRD-PARTY-NOTICES.md').read_text(encoding='utf-8')
        ports = [p for p in sorted((HERE / 'recipes').glob('*.py'))
                 if re.search(r'emitter\.rs|src/ser\.rs|src/de\.rs', p.read_text(encoding='utf-8'))]
        self.assertTrue(ports)
        for port in ports:
            self.assertIn(port.name, notices)
        for holder in ('Kirill Simonov', 'Ingy döt Net', 'Antoine Catton', 'David Tolnay'):
            self.assertIn(holder, notices)


class FixtureSources(unittest.TestCase):
    """Every fixture copy is, byte for byte, a blob of the public commit its index row cites."""

    def test_every_fixture_copy_is_the_blob_of_the_public_commit_it_cites(self):
        repository = Path(os.environ.get('E54_SOURCE_REPO', HERE.parents[3]))
        main, _ = audit_tail.read_pins()
        rows = [line.split('\t') for line in (HERE / 'fixtures' / 'INDEX.tsv').read_text(encoding='utf-8').split('\n')[:-1]]
        self.assertEqual(len(rows), 95)
        wrong = []
        for name, digest, source in rows:
            path, ref = source.rsplit('@', 1)
            commit = main if ref == 'main' else ref
            probe = subprocess.run(['git', '-C', str(repository), 'cat-file', '-e', commit + '^{commit}'],
                                   capture_output=True)
            if probe.returncode != 0:
                self.skipTest(f'{commit} is not in {repository}; set E54_SOURCE_REPO to a full clone')
            blob = subprocess.run(['git', '-C', str(repository), 'show', f'{commit}:{path}'], capture_output=True)
            data = (HERE / 'fixtures' / name).read_bytes()
            if blob.returncode != 0 or blob.stdout != data or hashlib.sha256(data).hexdigest() != digest:
                wrong.append(name)
        self.assertEqual(wrong, [])


def git_in(repository, *arguments):
    return subprocess.run(['git', '-C', str(repository), *arguments], capture_output=True)


def source_repository():
    return Path(os.environ.get('E54_SOURCE_REPO', HERE.parents[3]))


def read_rust_pins():
    rows = [line.split('\t') for line in (HERE / 'recipes' / 'rust_source_pins.tsv').read_text(encoding='utf-8').split('\n')[:-1]]
    return [dict(zip(('recipe', 'path', 'blob', 'commit', 'ref', 'items'), row)) for row in rows]


def recipe_docstring(name):
    import ast
    return ast.get_docstring(ast.parse((HERE / 'recipes' / (name + '.py')).read_text(encoding='utf-8')), clean=False)


def defines_item(text, item):
    return re.search(r'(?m)^[ \t]*(?:pub(?:\([a-z]+\))?\s+)?(?:(?:async|const|unsafe)\s+)*fn\s+' + re.escape(item) + r'\b'
                     r'|^[ \t]*(?:pub(?:\([a-z]+\))?\s+)?(?:const|static|struct)\s+' + re.escape(item) + r'\b', text)


# Files a recipe header names that are not repository files: the registry crates it ports (pinned by the public
# Cargo.lock checksums, named in the header).
CRATE_FILES = {'src/ser.rs', 'src/de.rs', 'src/emitter.rs', 'src/libyaml/emitter.rs'}


def rust_files_named(doc):
    """Every Rust file name or path a header names, braces expanded: `a/{b,c}.rs` is `a/b.rs` and `a/c.rs`."""
    names = set()
    for token in re.findall(r'[A-Za-z0-9_./{},*-]+\.rs\b', doc):
        match = re.match(r'(.*)\{([^}]*)\}\.rs$', token)
        names.update([match.group(1) + part + '.rs' for part in match.group(2).split(',')] if match else [token])
    return {n for n in names if n not in CRATE_FILES}


class RustPins(unittest.TestCase):
    """A recipe header names only Rust that is public; the pin table says exactly which blob and where."""

    RECIPES = ('core_lib', 'e47', 'e48', 'f2', 'infra_lib', '_e48_writer', '_infra_emit', '_e48_libyaml')

    def test_no_recipe_or_readme_names_a_commit_that_is_on_no_public_ref(self):
        pins = (HERE / 'recipes' / 'rust_source_pins.tsv').read_text(encoding='utf-8')
        sources = list((HERE / 'recipes').glob('*.py')) + [HERE / 'README.md', HERE / 'generate.py']
        for path in sources:
            text = path.read_text(encoding='utf-8')
            self.assertNotIn('22a617686', text, path.name)
            self.assertNotIn('capture commit', text, path.name)
            for token in re.findall(r'\b[0-9a-f]{40}\b', text):
                self.assertTrue(token in pins or token in audit_tail.PINS.read_text(encoding='utf-8')
                                or token in (HERE / 'fixtures' / 'INDEX.tsv').read_text(encoding='utf-8'),
                                f'{path.name}: {token} is not a pinned blob or commit')

    def test_every_rust_file_a_header_names_has_a_pin_row_for_that_recipe(self):
        rows = read_rust_pins()
        unpinned = []
        for recipe in self.RECIPES:
            doc = recipe_docstring(recipe)
            paths = [row['path'] for row in rows if row['recipe'] == recipe]
            for name in sorted(rust_files_named(doc)):
                if not any(path == name or path.endswith('/' + name) for path in paths):
                    unpinned.append(f'{recipe}: {name}')
        self.assertEqual(unpinned, [])

    def test_a_pin_row_names_a_known_recipe_a_full_blob_and_a_full_commit(self):
        for row in read_rust_pins():
            self.assertIn(row['recipe'], self.RECIPES)
            self.assertRegex(row['blob'], r'^[0-9a-f]{40}$')
            self.assertRegex(row['commit'], r'^[0-9a-f]{40}$')
            self.assertTrue(row['ref'] == 'main' or re.match(r'^pull/[0-9]+$', row['ref']), row)
            self.assertTrue(row['path'].endswith('.rs'), row)

    def test_the_two_documents_without_a_public_source_are_the_only_recipe_items_not_pinned(self):
        # Every item a header lists for a pinned file is in some row for it; `project_with_big_task` is the
        # exception that the header says is defined here, and no row may claim it.
        for row in read_rust_pins():
            self.assertNotIn('project_with_big_task', row['items'].split(','))
            self.assertNotIn('e50_yaml_memory_enforcement', row['path'])
        self.assertIn('NOT a port', recipe_docstring('f2'))

    def test_every_pin_row_is_the_blob_at_its_path_in_its_commit_and_defines_its_items(self):
        repository = source_repository()
        checked = 0
        for row in read_rust_pins():
            if git_in(repository, 'cat-file', '-e', row['commit'] + '^{commit}').returncode == 0:
                found = git_in(repository, 'rev-parse', f"{row['commit']}:{row['path']}")
                self.assertEqual(found.stdout.decode().strip(), row['blob'], row)
            elif git_in(repository, 'cat-file', '-e', row['blob'] + '^{blob}').returncode != 0:
                continue
            text = git_in(repository, 'cat-file', 'blob', row['blob']).stdout.decode('utf-8')
            missing = [item for item in row['items'].split(',') if item != '-' and not defines_item(text, item)]
            self.assertEqual(missing, [], row)
            checked += 1
        if checked == 0:
            self.skipTest(f'no pinned commit or blob is in {repository}; set E54_SOURCE_REPO to a full clone')

    def test_the_slice_one_header_and_the_pin_rows_cite_the_same_blobs(self):
        rows = [row for row in read_rust_pins() if row['recipe'] == 'core_lib']
        doc = recipe_docstring('core_lib')
        self.assertEqual(len(rows), 5)
        for row in rows:
            self.assertIn(row['blob'], doc, row['path'])
            self.assertIn(row['commit'], doc, row['path'])


class BigTask(unittest.TestCase):
    """The two `project_with_big_task` documents have no public Rust source: their definition is checked here."""

    @classmethod
    def setUpClass(cls):
        import f2
        cls.f2 = f2

    def structure(self, items):
        text = self.f2._f2_big_task(items)
        lines = text.split('\n')[:-1]
        entries = [line for line in lines if line.startswith('- ')]
        keys = [line for line in lines if not line.startswith('- ')]
        return text, entries, keys

    def test_each_document_is_a_task_whose_labels_list_has_exactly_the_requested_items(self):
        for items in self.f2.BIG_TASK_ITEMS:
            _text, entries, _keys = self.structure(items)
            self.assertEqual(entries, ['- x'] * items)

    def test_each_document_has_the_ten_task_keys_the_definition_names(self):
        _text, _entries, keys = self.structure(1000)
        self.assertEqual([k.split(':')[0] for k in keys], ['id', 'title', 'status', 'priority', 'labels', 'created_at',
                                                           'updated_at', 'attempts', 'max_attempts', 'description'])

    def test_each_document_stays_under_the_one_mebibyte_source_limit(self):
        for items in self.f2.BIG_TASK_ITEMS:
            self.assertLess(len(self.f2._f2_big_task(items).encode('utf-8')), 1024 * 1024)

    def test_each_document_stays_under_the_expanded_node_bound_by_its_defined_count(self):
        for items in self.f2.BIG_TASK_ITEMS:
            _text, entries, keys = self.structure(items)
            nodes = len(entries) + len(keys) + (len(keys) - 1) + 1 + 1   # items, keys, scalar values, sequence, root
            self.assertEqual(nodes, items + 21)
            self.assertLess(nodes, 200_000)

    def test_the_large_document_is_the_largest_multiple_of_ten_thousand_under_the_node_bound(self):
        large = max(self.f2.BIG_TASK_ITEMS)
        self.assertLess(large + 21, 200_000)
        self.assertGreaterEqual(large + 10_000 + 21, 200_000)
        self.assertEqual(large % 10_000, 0)

    def test_each_document_is_a_document_the_signed_expectation_plans(self):
        import lzma
        planned = {line[2:14] for line in lzma.decompress((HERE / 'expected-rows.tsv.xz').read_bytes()).decode().split('\n')
                   if line.startswith('D:')}
        for items in self.f2.BIG_TASK_ITEMS:
            digest = hashlib.sha256(self.f2._f2_big_task(items).encode('utf-8')).hexdigest()
            self.assertIn(digest[:12], planned, items)

    def test_the_bounds_and_fields_the_definition_relies_on_are_in_the_public_sources(self):
        repository = source_repository()
        main, _ = audit_tail.read_pins()
        if git_in(repository, 'cat-file', '-e', main + '^{commit}').returncode != 0:
            self.skipTest(f'{main} is not in {repository}; set E54_SOURCE_REPO to a full clone')

        def at_main(path):
            return git_in(repository, 'show', f'{main}:{path}').stdout.decode('utf-8')
        definition = at_main('crates/orch-core/src/definition_yaml.rs')
        self.assertRegex(definition, r'const MAX_YAML_EXPANDED_NODES: u64 = 200_000;')
        self.assertIn('nodes: 200_000', at_main('crates/orch-infra/src/import/document.rs'))
        self.assertRegex(at_main('crates/orch-core/src/definition_yaml.rs') + at_main('crates/orch-infra/src/import/document.rs'),
                         r'1024 \* 1024|1_048_576')
        task = at_main('crates/orch-domain/src/task.rs')
        for field in ('id', 'title', 'status', 'priority', 'labels', 'created_at', 'updated_at', 'attempts',
                      'max_attempts', 'description'):
            self.assertRegex(task, r'pub ' + field + r': ')
        self.assertIn('2025-01-01T00:00:00.000Z', at_main('crates/orch-core/src/test_support/factories.rs'))


class TailRenderer(unittest.TestCase):
    SLOTS = ['I:UlddlUl', 'P:/lll/llll/.llldddU', 'T:0:3', 'T:1:0', 'N:ddddd', 'U:xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx']
    TEMPLATE = ('id: agt_\x1f0\x1f\nworkspace: \x1f1\x1f\ncreated: \'\x1f2\x1f\'\nupdated: \'\x1f3\x1f\'\n'
                'addr: 127.0.0.1:\x1f4\x1f\nctl: \x1f5\x1f\nsame: \x1f0\x1f\n')

    def render(self, seed):
        return _tail_render.render(self.TEMPLATE, self.SLOTS, seed).decode()

    def test_the_same_seed_gives_the_same_document(self):
        self.assertEqual(self.render(7), self.render(7))

    def test_a_different_seed_gives_a_different_document(self):
        self.assertNotEqual(self.render(7), self.render(8))

    def test_a_repeated_slot_stays_equal_inside_one_document(self):
        text = self.render(3)
        first = re.search(r'id: agt_(\S+)', text).group(1)
        self.assertIn(f'same: {first}', text)

    def test_a_token_keeps_the_length_and_character_classes_of_its_shape(self):
        text = self.render(5)
        self.assertRegex(text, r'id: agt_[A-Z][a-z][0-9]{2}[a-z][A-Z][a-z]\n')
        self.assertRegex(text, r'workspace: /[a-z]{3}/[a-z]{4}/\.[a-z]{3}[0-9]{3}[A-Z]\n')
        self.assertRegex(text, r'addr: 127\.0\.0\.1:[1-9][0-9]{4}\n')

    def test_timestamps_keep_the_order_of_their_rank_and_their_format(self):
        for seed in range(50):
            text = self.render(seed)
            created = re.search(r"created: '(\S+)'", text).group(1)
            updated = re.search(r"updated: '(\S+)'", text).group(1)
            self.assertRegex(created, r'^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$')
            self.assertRegex(updated, r'^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$')
            self.assertLess(created[:19], updated[:19])


if __name__ == '__main__':
    unittest.main()
