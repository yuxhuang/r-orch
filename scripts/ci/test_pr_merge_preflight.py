#!/usr/bin/env python3
"""Real Git fixtures for the PR preflight; no GitHub or Rust build needed."""
import os
import json
import shlex
import re
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts/ci/pr_merge_preflight.sh'


class MergePreflight(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.repo = self.root / 'checkout'
        self.repo.mkdir()
        self.env = dict(os.environ, HOME=str(self.root), GIT_CONFIG_NOSYSTEM='1',
                        GIT_AUTHOR_NAME='CI fixture', GIT_COMMITTER_NAME='CI fixture',
                        GIT_AUTHOR_EMAIL='ci@example.invalid',
                        GIT_COMMITTER_EMAIL='ci@example.invalid')
        self.git('init', '-q')
        self.base = self.commit()
        self.head = self.commit(self.base)
        self.other = self.commit(self.head)
        self.merge = self.commit(self.base, self.head)
        self.git('checkout', '-q', '--detach', self.merge)
        self.remote = self.root / 'origin.git'
        self.git('init', '--bare', '-q', str(self.remote))
        self.git('remote', 'add', 'origin', str(self.remote))
        self.publish(self.base, self.head)
        self.output = self.root / 'output'
        self.api = self.root / 'pr.json'
        self.identity = dict(number=7, state='open',
                             base=dict(ref='main', repo=dict(full_name='owner/repo')),
                             head=dict(sha=self.head))
        self.api.write_text(json.dumps(self.identity))
        bindir = self.root / 'api-bin'
        bindir.mkdir()
        curl = bindir / 'curl'
        curl.write_text('#!/bin/sh\ncat "$PR_FIXTURE"\n')
        curl.chmod(0o700)
        self.env.update(PATH=str(bindir) + os.pathsep + self.env['PATH'],
                        PR_FIXTURE=str(self.api))

    def git(self, *args):
        return subprocess.check_output(['git', *args], cwd=self.repo,
                                       env=self.env, input='', text=True).strip()

    def commit(self, *parents):
        tree = self.git('hash-object', '-t', 'tree', '--stdin')
        args = ['commit-tree', tree, '-m', 'fixture']
        for parent in parents:
            args += ['-p', parent]
        return self.git(*args)

    def publish(self, base, head):
        self.git('push', '-q', '--force', 'origin',
                 f'{base}:refs/heads/main', f'{head}:refs/pull/7/head')

    def run_preflight(self, **env):
        self.output.write_text('')
        settings = dict(self.env, PR_BASE_REF='main', PR_NUMBER='7',
                        GITHUB_OUTPUT=str(self.output), PR_HEAD_SHA=self.head,
                        GITHUB_REPOSITORY='owner/repo', PR_MERGE_TIMEOUT_SECONDS='1')
        settings.update(env)
        result = subprocess.run(['bash', str(SCRIPT)], cwd=self.repo,
                                env=settings,
                                text=True, capture_output=True, timeout=30)
        return result

    def assert_refused(self):
        result = self.run_preflight()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.output.read_text(), '')
        self.assertIn('observed', result.stdout)
        self.assertIn('expected', result.stdout)
        return result

    def test_matching_pair_exports_actual_merge(self):
        result = self.run_preflight()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={self.merge}\nbase={self.base}\n')
        for sha in [self.base, self.head, self.merge]:
            self.assertIn(sha, result.stdout)

    def test_stale_event_resolves_current_merge(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        result = self.run_preflight()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={current}\nbase={self.other}\n')

    def test_retarget_requires_new_event(self):
        self.identity['base']['ref'] = 'release'
        self.api.write_text(json.dumps(self.identity))
        self.assert_refused()

    def test_wrong_pr_identity_is_refused(self):
        self.identity['number'] = 8
        self.api.write_text(json.dumps(self.identity))
        self.assert_refused()

    def test_closed_pr_is_refused(self):
        self.identity['state'] = 'closed'
        self.api.write_text(json.dumps(self.identity))
        result = self.assert_refused()
        self.assertIn('"state": "closed"', result.stdout)
        self.assertIn('live PR metadata differs from event', result.stderr)

    def test_wrong_base_repository_is_refused(self):
        self.identity['base']['repo']['full_name'] = 'owner/other'
        self.api.write_text(json.dumps(self.identity))
        result = self.assert_refused()
        self.assertIn('"repository": "owner/other"', result.stdout)
        self.assertIn('live PR metadata differs from event', result.stderr)

    def test_changed_api_head_is_refused_even_if_refs_lag(self):
        self.identity['head']['sha'] = self.other
        self.api.write_text(json.dumps(self.identity))
        result = self.assert_refused()
        self.assertIn('expected event', result.stdout)
        self.assertIn('observed PR', result.stdout)
        self.assertIn(self.other, result.stdout)

    def shim_git(self, before='', after=''):
        real_git = subprocess.check_output(['which', 'git'], text=True).strip()
        bindir = self.root / 'git-bin'
        bindir.mkdir()
        shim = bindir / 'git'
        shim.write_text(f'#!/bin/bash\nreal_git={shlex.quote(real_git)}\n' + before +
                        '\n"$real_git" "$@"\nstatus=$?\n' + after + '\nexit "$status"\n')
        shim.chmod(0o700)
        self.env['PATH'] = str(bindir) + os.pathsep + self.env['PATH']

    def count_calls(self, git_before=''):
        """Log every API request and Git subcommand; `git_before` runs after logging."""
        log = self.root / 'calls'
        curl = self.root / 'api-bin' / 'curl'
        curl.write_text(f'#!/bin/sh\necho api >> {shlex.quote(str(log))}\ncat "$PR_FIXTURE"\n')
        self.shim_git(before=f'echo "$1" >> {shlex.quote(str(log))}\n' + git_before)
        return log

    def calls(self, log):
        names = log.read_text().split() if log.exists() else []
        return {name: names.count(name) for name in ('api', 'ls-remote', 'fetch')}

    def test_stale_advertised_merge_is_fetched_once_and_polled_slowly(self):
        # Before the change this made about two API requests a second and
        # fetched the same rejected object every second (#415).
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        log = self.count_calls()
        started = time.monotonic()
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='4')
        self.assertLess(time.monotonic() - started, 6)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.output.read_text(), '')
        self.assertIn('deadline expired', result.stderr)
        calls = self.calls(log)
        self.assertEqual(calls['fetch'], 1, calls)
        self.assertEqual(result.stdout.count('observed candidate'), 1)
        # Reads at 0s (twice, around the one fetch), 1s and 3s; the next
        # pause (3s) outlasts the deadline.
        self.assertTrue(3 <= calls['api'] <= 4, calls)
        self.assertEqual(calls['api'], calls['ls-remote'])

    def test_unpublished_merge_is_polled_slowly(self):
        self.publish(self.other, self.head)
        log = self.count_calls()
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='4')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.output.read_text(), '')
        calls = self.calls(log)
        self.assertEqual(calls['fetch'], 0, calls)
        self.assertTrue(2 <= calls['api'] <= 3, calls)
        self.assertEqual(calls['api'], calls['ls-remote'])

    def test_rejected_merge_is_refetched_when_the_pair_changes(self):
        # The same stale object stays advertised while the target tip moves
        # on: it was rejected for the old pair only, so it is checked again.
        newer_base = self.commit(self.other)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        marker = shlex.quote(str(self.root / 'moved'))
        log = self.count_calls(f"""
# Move the target before the second read that follows the fetch.
if [[ "$1" == ls-remote && -f {marker}.read ]]; then
  "$real_git" push -q --force origin {newer_base}:refs/heads/main
fi
[[ "$1" != ls-remote || ! -f {marker}.fetched ]] || touch {marker}.read
[[ "$1" != fetch ]] || touch {marker}.fetched
""")
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='4')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.output.read_text(), '')
        self.assertEqual(self.calls(log)['fetch'], 2, result.stdout)
        self.assertIn(newer_base, result.stdout)

    def shim_sleep(self, *steps):
        """Replace `sleep` with a recorder that never waits.

        Step N (1-based) runs `steps[N-1]` after the Nth request is logged, so a
        fixture scripts how the remote changes between polls. Returns the log.
        """
        log = self.root / 'sleeps'
        bindir = self.root / 'sleep-bin'
        bindir.mkdir()
        shim = bindir / 'sleep'
        cases = ''.join(f'  {n})\n{step or "    :"}\n    ;;\n' for n, step in enumerate(steps, 1))
        real_git = subprocess.check_output(['which', 'git'], text=True).strip()
        shim.write_text(f'#!/bin/bash\nreal_git={shlex.quote(real_git)}\n'
                        f'echo "$1" >> {shlex.quote(str(log))}\n'
                        f'case "$(wc -l < {shlex.quote(str(log))})" in\n{cases}esac\n')
        shim.chmod(0o700)
        self.env['PATH'] = str(bindir) + os.pathsep + self.env['PATH']
        return log

    def fetched(self):
        """Log the object each fetch asks for; returns the log path."""
        log = self.root / 'fetched'
        self.shim_git(before=f'[[ "$1" != fetch ]] || echo "${{@: -1}}" >> {shlex.quote(str(log))}')
        return log

    def remote_cmd(self, *args):
        return f'    "$real_git" {" ".join(shlex.quote(str(a)) for a in args)}'

    def lines(self, log):
        return log.read_text().split() if log.exists() else []

    def test_rejection_does_not_survive_an_unpublished_poll(self):
        # P5: stale A, then no merge ref, then A again is a new observation.
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        advertise = lambda sha: self.remote_cmd('push', '-q', '--force', 'origin',
                                                f'{sha}:refs/pull/7/merge')
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        fetched = self.fetched()
        self.shim_sleep(self.remote_cmd('push', '-q', 'origin', ':refs/pull/7/merge'),
                        advertise(self.merge), advertise(current))
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='120')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.lines(fetched), [self.merge, self.merge, current])
        self.assertEqual(self.output.read_text(), f'merge={current}\nbase={self.other}\n')

    def test_rejection_does_not_survive_a_ref_that_vanishes_during_fetch(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        marker = shlex.quote(str(self.root / 'vanished'))
        log = self.root / 'fetched'
        self.shim_git(before=f'[[ "$1" != fetch ]] || echo "${{@: -1}}" >> {shlex.quote(str(log))}',
                      after=f'if [[ "$1" == fetch && ! -f {marker} ]]; then\n  touch {marker}\n'
                            f'  "$real_git" push -q origin :refs/pull/7/merge\nfi')
        self.shim_sleep(self.remote_cmd('push', '-q', '--force', 'origin', f'{self.merge}:refs/pull/7/merge'),
                        self.remote_cmd('push', '-q', '--force', 'origin', f'{current}:refs/pull/7/merge'))
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='120')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.lines(log), [self.merge, self.merge, current])

    def test_rejection_holds_while_the_same_stale_merge_stays_advertised(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        fetched = self.fetched()
        self.shim_sleep('', '', '', self.remote_cmd('push', '-q', '--force', 'origin',
                                                    f'{current}:refs/pull/7/merge'))
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='120')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.lines(fetched), [self.merge, current])

    def test_backoff_requests_are_deterministic_under_one_deadline(self):
        # Declared sequence 1, 2, 3, 4, then the 5 s cap, with no real waiting.
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        sleeps = self.shim_sleep('', '', '', '', '', self.remote_cmd(
            'push', '-q', '--force', 'origin', f'{current}:refs/pull/7/merge'))
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='120')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.lines(sleeps), ['1', '2', '3', '4', '5', '5'])
        self.assertEqual(self.output.read_text(), f'merge={current}\nbase={self.other}\n')

    def test_single_failed_api_lookup_is_not_retried(self):
        # P8: a failed lookup refuses at once; #415 asks whether that should change.
        self.publish(self.other, self.head)
        log = self.count_calls()
        curl = self.root / 'api-bin' / 'curl'
        curl.write_text(curl.read_text() + 'exit 22\n')
        result = self.assert_refused()
        self.assertIn('live PR lookup failed', result.stderr)
        self.assertEqual(self.calls(log), dict(api=1, **{'ls-remote': 0, 'fetch': 0}))

    def test_single_failed_ref_lookup_is_not_retried(self):
        log = self.count_calls('[[ "$1" != ls-remote ]] || exit 128')
        result = self.assert_refused()
        self.assertIn('live ref lookup failed', result.stderr)
        self.assertEqual(self.calls(log), dict(api=1, **{'ls-remote': 1, 'fetch': 0}))

    def test_fast_path_does_not_fetch(self):
        self.shim_git(before='[[ "$1" != fetch ]] || exit 99')
        result = self.run_preflight()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_delayed_publication(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        marker = shlex.quote(str(self.root / 'published'))
        self.shim_git(after=f"""
if [[ "$1" == ls-remote && ! -f {marker} ]]; then
  touch {marker}
  "$real_git" push -q --force origin {current}:refs/pull/7/merge
fi
""")
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='5')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={current}\nbase={self.other}\n')
        self.assertIn('awaiting publication', result.stdout)

    def test_base_moves_during_fetch(self):
        current = self.commit(self.other, self.head)
        newer_base = self.commit(self.other)
        newer = self.commit(newer_base, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        marker = shlex.quote(str(self.root / 'moved'))
        self.shim_git(after=f"""
if [[ "$1" == fetch && ! -f {marker} ]]; then
  touch {marker}
  "$real_git" push -q --force origin {newer_base}:refs/heads/main {newer}:refs/pull/7/merge
fi
""")
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='5')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={newer}\nbase={newer_base}\n')

    def test_base_moves_before_fast_path_publication(self):
        current = self.commit(self.other, self.head)
        # The first lookup returns the original pair, then main advances.
        marker = shlex.quote(str(self.root / 'moved'))
        self.shim_git(after=f"""
if [[ "$1" == ls-remote && ! -f {marker} ]]; then
  touch {marker}
  "$real_git" push -q --force origin {self.other}:refs/heads/main {current}:refs/pull/7/merge
fi
""")
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='5')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={current}\nbase={self.other}\n')

    def test_api_head_changes_after_fetch(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        self.identity['head']['sha'] = self.other
        changed = self.root / 'changed.json'
        changed.write_text(json.dumps(self.identity))
        self.shim_git(after=f'if [[ "$1" == fetch ]]; then\n'
                      f'  cp {shlex.quote(str(changed))} "$PR_FIXTURE"\nfi')
        self.assert_refused()

    def test_fetch_failure_is_refused(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        self.shim_git(before='[[ "$1" != fetch ]] || exit 1')
        result = self.assert_refused()
        self.assertIn('candidate fetch failed', result.stderr)

    def test_head_moves_during_fetch(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        self.shim_git(after=f'if [[ "$1" == fetch ]]; then\n'
                      f'  "$real_git" push -q --force origin {self.other}:refs/pull/7/head\nfi')
        self.assert_refused()

    def test_target_changes_after_fetch(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        self.identity['base']['ref'] = 'release'
        changed = self.root / 'changed.json'
        changed.write_text(json.dumps(self.identity))
        self.shim_git(after=f'if [[ "$1" == fetch ]]; then\n'
                      f'  cp {shlex.quote(str(changed))} "$PR_FIXTURE"\nfi')
        self.assert_refused()

    def test_api_failure_with_valid_json(self):
        curl = self.root / 'api-bin' / 'curl'
        curl.write_text('#!/bin/sh\ncat "$PR_FIXTURE"\nexit 1\n')
        self.assert_refused()

    def test_malformed_api_response(self):
        self.api.write_text('{')
        self.assert_refused()

    def test_fetch_timeout_uses_total_deadline(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge')
        self.shim_git(before='if [[ "$1" == fetch ]]; then exec sleep 120; fi')
        started = time.monotonic()
        result = self.assert_refused()
        self.assertLess(time.monotonic() - started, 3)
        self.assertIn('deadline expired', result.stderr)

    def test_unpublished_merge_expires_without_output(self):
        self.publish(self.other, self.head)
        started = time.monotonic()
        result = self.assert_refused()
        self.assertLess(time.monotonic() - started, 3)
        self.assertIn('deadline expired', result.stderr)

    def test_invalid_published_parent_order_expires(self):
        invalid = self.commit(self.head, self.other)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{invalid}:refs/pull/7/merge')
        self.assert_refused()

    def test_identity_validation_survives_python_optimization(self):
        self.identity['head']['sha'] = self.other
        self.api.write_text(json.dumps(self.identity))
        result = self.run_preflight(PYTHONOPTIMIZE='1')
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(self.output.read_text(), '')

    def test_stale_base(self):
        self.publish(self.other, self.head)
        self.assert_refused()

    def test_stale_head(self):
        self.publish(self.base, self.other)
        self.assert_refused()

    def test_reversed_parents(self):
        self.git('checkout', '-q', '--detach', self.commit(self.head, self.base))
        self.assert_refused()

    def test_single_parent_is_not_a_merge(self):
        self.git('checkout', '-q', '--detach', self.head)
        self.assert_refused()

    def test_three_parents_are_refused(self):
        self.git('checkout', '-q', '--detach', self.commit(self.base, self.head, self.other))
        self.assert_refused()

    def test_missing_live_head(self):
        self.git('push', '-q', 'origin', ':refs/pull/7/head')
        self.assert_refused()

    def test_lookup_failure(self):
        self.git('remote', 'set-url', 'origin', str(self.root / 'missing.git'))
        self.assert_refused()

    def test_missing_live_base(self):
        self.git('push', '-q', 'origin', ':refs/heads/main')
        self.assert_refused()

    def test_depth_two_checkout_preserves_both_parents(self):
        self.git('push', '-q', 'origin', f'{self.merge}:refs/pull/7/merge')
        shallow = self.root / 'shallow'
        self.git('clone', '-q', '--depth=2', '--branch', 'main',
                 self.remote.as_uri(), str(shallow))
        self.repo = shallow
        self.git('fetch', '-q', '--depth=2', 'origin', 'refs/pull/7/merge')
        self.git('checkout', '-q', '--detach', 'FETCH_HEAD')
        self.assertEqual(self.git('rev-parse', '--is-shallow-repository'), 'true')
        result = self.run_preflight()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={self.merge}\nbase={self.base}\n')

    def test_stale_depth_two_checkout_fetches_advertised_object(self):
        current = self.commit(self.other, self.head)
        self.publish(self.other, self.head)
        self.git('push', '-q', 'origin', f'{current}:refs/pull/7/merge',
                 f'{self.merge}:refs/pull/7/event')
        shallow = self.root / 'shallow'
        self.git('clone', '-q', '--depth=2', '--branch', 'main',
                 self.remote.as_uri(), str(shallow))
        self.repo = shallow
        self.git('fetch', '-q', '--depth=2', 'origin', 'refs/pull/7/event')
        self.git('checkout', '-q', '--detach', 'FETCH_HEAD')
        absent = subprocess.run(['git', 'cat-file', '-e', current], cwd=self.repo,
                                env=self.env, capture_output=True)
        self.assertNotEqual(absent.returncode, 0)
        result = self.run_preflight(PR_MERGE_TIMEOUT_SECONDS='5')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f'merge={current}\nbase={self.other}\n')

    def test_hung_lookup_is_bounded(self):
        bindir = self.root / 'bin'
        bindir.mkdir()
        real_git = subprocess.check_output(['which', 'git'], text=True).strip()
        shim = bindir / 'git'
        shim.write_text('#!/bin/bash\nif [[ "$1" == ls-remote ]]; then\n'
                        f'exec sleep 120\nfi\nexec {real_git} "$@"\n')
        shim.chmod(0o700)
        self.env['PATH'] = str(bindir) + os.pathsep + self.env['PATH']
        started = time.monotonic()
        self.assert_refused()
        self.assertLess(time.monotonic() - started, 28)

    def test_lookup_failure_with_matching_stdout(self):
        # Model a transport failing after printing partial/matching refs.
        bindir = self.root / 'bin'
        bindir.mkdir()
        real_git = subprocess.check_output(['which', 'git'], text=True).strip()
        shim = bindir / 'git'
        shim.write_text('#!/bin/bash\nif [[ "$1" == ls-remote ]]; then\n'
                        f"printf '%s\\t%s\\n' '{self.base}' refs/heads/main '{self.head}' refs/pull/7/head\n"
                        f'exit 1\nfi\nexec {real_git} "$@"\n')
        shim.chmod(0o700)
        self.env['PATH'] = str(bindir) + os.pathsep + self.env['PATH']
        self.assert_refused()


class WorkflowConditions(unittest.TestCase):
    """Evaluate this workflow's boolean subset, including implicit success().

    These local controls are not a substitute for GitHub execution receipts.
    """
    def condition(self, job, event, preflight, changes='success', mode='all', merge='verified-merge', base='verified-base'):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        # Stop at the next top-level job, not a job property.
        body = re.split(r'\n  (?=\S)', workflow.split(f'\n  {job}:\n', 1)[1])[0]
        expression = re.search(r'^    if: (.*)$', body, re.M)[1]
        expression = expression.removeprefix('${{').removesuffix('}}').strip()
        dependencies = re.search(r'^    needs: (.*)$', body, re.M)
        results = dict(preflight=preflight, changes=changes)
        if not re.search(r'\b(always|cancelled|success|failure)\(', expression):
            # Actions adds success() unless a status function is present.
            names = dependencies[1].strip('[]').split(', ') if dependencies else []
            if any(results[name] != 'success' for name in names):
                return False
        scope = dict(
            github=SimpleNamespace(event_name=event, ref='refs/heads/main'),
            needs=SimpleNamespace(
                preflight=SimpleNamespace(result=preflight,
                                          outputs=SimpleNamespace(merge=merge, base=base)),
                changes=SimpleNamespace(result=changes,
                                        outputs=SimpleNamespace(mode=mode))),
            always=lambda: True, cancelled=lambda: False)
        expression = expression.replace('&&', ' and ').replace('||', ' or ')
        expression = re.sub(r'!(?!=)', ' not ', expression)
        return bool(eval(expression, {'__builtins__': {}}, scope))

    def admission(self, event, preflight, changes='success', mode='all',
                  merge='verified-merge', base='verified-base'):
        # Execute the actual first check step, with its actual Actions env wiring.
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        body = workflow.split('      - name: Require valid classification\n', 1)[1]
        body = body.split('      - uses:', 1)[0]
        values = {'github.event_name': event, 'github.ref': 'refs/heads/main',
                  'needs.preflight.result': preflight,
                  'needs.preflight.outputs.merge': merge,
                  'needs.preflight.outputs.base': base,
                  'needs.changes.result': changes, 'needs.changes.outputs.mode': mode}
        env = dict(os.environ)
        for name, expression in re.findall(r'^          (\w+): \$\{\{ (.*?) \}\}$', body, re.M):
            env[name] = values[expression]
        script = body.split('        run: |\n', 1)[1]
        script = '\n'.join(line[10:] for line in script.splitlines())
        return subprocess.run(['bash', '-c', script], env=env,
                              capture_output=True, text=True, timeout=5).returncode

    def test_stale_or_indeterminate_fails_required_check_before_costly_steps(self):
        for result in ['failure', 'cancelled', 'skipped', '', 'success']:
            for merge in ['', 'verified-merge']:
                if result == 'success' and merge:
                    continue
                for changes in ['skipped', 'success', 'failure', '']:
                    with self.subTest(result=result, merge=merge, changes=changes):
                        self.assertTrue(self.condition('check', 'pull_request', result,
                                                       changes=changes, merge=merge))
                        self.assertNotEqual(self.admission('pull_request', result,
                                                          changes=changes, merge=merge), 0)
                        for job in ['changes', 'test']:
                            self.assertFalse(self.condition(job, 'pull_request', result,
                                                            changes=changes, merge=merge))
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        check = workflow.split('\n  check:\n', 1)[1].split('\n  test:\n', 1)[0]
        self.assertEqual(check.split('    steps:\n', 1)[1].splitlines()[0],
                         '      - name: Require valid classification')
        for job in ['changes', 'check', 'test']:
            body = re.split(r'\n  (?=\S)', workflow.split(f'\n  {job}:\n', 1)[1])[0]
            self.assertIn('preflight', re.search(r'^    needs: (.*)$', body, re.M)[1])

    def test_missing_verified_base_blocks_downstream_and_fails_check(self):
        self.assertNotEqual(self.admission('pull_request', 'success', base=''), 0)
        self.assertTrue(self.condition('check', 'pull_request', 'success', base=''))
        for job in ['changes', 'test']:
            self.assertFalse(self.condition(job, 'pull_request', 'success', base=''))

    def test_checkout_and_selector_share_verified_pair(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text()
        for job in ['changes', 'check', 'test']:
            body = re.split(r'\n  (?=\S)', workflow.split(f'\n  {job}:\n', 1)[1])[0]
            self.assertIn('ref: ${{ needs.preflight.outputs.merge || github.sha }}', body)
        changes = workflow.split('\n  changes:\n', 1)[1].split('\n  check:\n', 1)[0]
        self.assertIn('PR_BASE: ${{ needs.preflight.outputs.base }}', changes)
        self.assertNotIn('github.event.pull_request.base.sha', changes)

    def test_failed_or_missing_classification_fails_check(self):
        for changes, mode in [('failure', 'all'), ('skipped', ''), ('', ''),
                              ('success', ''), ('success', 'unknown')]:
            with self.subTest(changes=changes, mode=mode):
                self.assertTrue(self.condition('check', 'pull_request', 'success',
                                               changes=changes, mode=mode))
                self.assertNotEqual(self.admission('pull_request', 'success',
                                                  changes=changes, mode=mode), 0)
                self.assertFalse(self.condition('test', 'pull_request', 'success',
                                                changes=changes, mode=mode))

    def test_matching_pair_keeps_required_jobs(self):
        for mode in ['packages', 'all', 'docs-only']:
            self.assertEqual(self.admission('pull_request', 'success', mode=mode), 0)
            for job in ['changes', 'check', 'test']:
                with self.subTest(mode=mode, job=job):
                    self.assertEqual(self.condition(job, 'pull_request', 'success',
                                                    mode=mode),
                                     job != 'test' or mode != 'docs-only')

    def test_push_keeps_all_jobs_despite_skipped_preflight(self):
        self.assertEqual(self.admission('push', 'skipped', merge=''), 0)
        for job in ['changes', 'check', 'test', 'ambient']:
            with self.subTest(job=job):
                self.assertTrue(self.condition(job, 'push', 'skipped'))

    def test_schedule_keeps_only_check(self):
        self.assertEqual(self.admission('schedule', 'skipped', changes='skipped',
                                        mode='', merge=''), 0)
        for job in ['changes', 'check', 'test', 'ambient']:
            with self.subTest(job=job):
                self.assertEqual(self.condition(job, 'schedule', 'skipped',
                                                changes='skipped', mode=''),
                                 job == 'check')


if __name__ == '__main__':
    unittest.main(verbosity=2)
