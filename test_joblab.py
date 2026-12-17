from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from joblab import KeyConflict, Queue, StaleClaim, summarize


class QueueTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'queue.sqlite3'
        self.now = 0
        self.queue = self.reopen()

    def reopen(self):
        return Queue(self.path, clock=lambda: self.now)

    def test_replay_across_restart_and_after_completion(self):
        job = self.queue.submit('a', [1, 3])
        restarted = self.reopen()
        self.assertEqual(restarted.submit('a', [1, 3]), job)
        restarted.complete(restarted.claim())
        self.assertEqual(self.reopen().submit('a', [1, 3]), job)
        self.assertIsNone(restarted.claim())

    def test_same_key_rejects_different_payload_or_retry_policy(self):
        self.queue.submit('a', [1])
        with self.assertRaises(KeyConflict):
            self.queue.submit('a', [2])
        with self.assertRaises(KeyConflict):
            self.queue.submit('a', [1], max_attempts=2)

    def test_validation_does_not_create_job(self):
        for invalid in ([], [True], [1.5], [1_000_001], [0] * 10_001):
            with self.subTest(invalid_type=type(invalid[0]).__name__ if invalid else 'empty'):
                with self.assertRaises(ValueError):
                    self.queue.submit('a', invalid)
        self.assertIsNone(self.queue.status('a'))

    def test_expired_claim_releases_and_fences_old_worker(self):
        self.queue.submit('a', [1, 2])
        first = self.queue.claim(lease_seconds=5)
        self.assertIsNone(self.queue.claim())
        self.now = 5
        with self.assertRaises(StaleClaim):
            self.queue.complete(first)
        second = self.reopen().claim()
        self.assertEqual((second.id, second.attempt), (first.id, 2))
        with self.assertRaises(StaleClaim):
            self.queue.complete(first)
        with self.assertRaises(StaleClaim):
            self.queue.fail(first)
        self.assertEqual(self.queue.complete(second)['mean'], {'numerator': 3, 'denominator': 2})
        with self.assertRaises(StaleClaim):
            self.queue.complete(second)
        state = self.reopen().status('a')
        self.assertEqual((state['state'], state['result']), ('done', summarize([1, 2])))
        self.assertIsNone(state['lease_until'])

    def test_expiry_at_last_attempt_moves_job_to_dead(self):
        self.queue.submit('a', [1], max_attempts=1)
        self.queue.claim(lease_seconds=1)
        self.now = 1
        self.assertIsNone(self.reopen().claim())
        self.assertEqual(self.queue.status('a')['state'], 'dead')
        self.assertEqual(self.queue.status('a')['error'], 'lease expired')

    def test_reported_failure_backs_off_then_stops(self):
        self.queue.submit('a', [1], max_attempts=2)
        self.queue.fail(self.queue.claim())
        self.now = 0.5
        self.assertIsNone(self.queue.claim())
        self.now = 1
        retry = self.queue.claim()
        self.assertEqual(retry.attempt, 2)
        self.queue.fail(retry)
        self.now = 100
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.status('a')['state'], 'dead')

    def test_concurrent_submits_share_one_row(self):
        start = Barrier(6, timeout=5)

        def submit():
            start.wait()
            return self.queue.submit('a', [1])

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(lambda _: submit(), range(6)))
        self.assertEqual(len(set(results)), 1)
        self.assertIsNotNone(self.queue.claim())
        self.assertIsNone(self.queue.claim())

    def test_concurrent_workers_do_not_share_a_claim(self):
        self.queue.submit('a', [1])
        start = Barrier(6, timeout=5)

        def claim():
            start.wait()
            return self.queue.claim()

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(lambda _: claim(), range(6)))
        self.assertEqual(sum(result is not None for result in results), 1)

    def test_cli_persists_between_processes(self):
        def run(*args):
            result = subprocess.run(
                [sys.executable, str(Path(__file__).with_name('joblab.py')),
                 '--db', str(self.path), *args], capture_output=True, text=True, check=True,
            )
            return json.loads(result.stdout)

        self.assertEqual(run('submit', 'sample', '4', '8')['job_id'], 1)
        self.assertEqual(run('work-once')['result']['mean']['numerator'], 6)
        self.assertEqual(run('status', 'sample')['state'], 'done')
        self.assertEqual(run('work-once'), {'state': 'idle'})

    def test_actual_process_exit_recovers_at_lease_deadline(self):
        self.queue.submit('a', [3, 7])
        worker = (
            'import os, sys; from joblab import Queue; '
            'claim = Queue(sys.argv[1], clock=lambda: 0).claim(lease_seconds=5); '
            'os._exit(23 if claim is not None else 24)'
        )
        result = subprocess.run([sys.executable, '-c', worker, str(self.path)],
                                cwd=Path(__file__).resolve().parent, check=False)
        self.assertEqual(result.returncode, 23)
        self.assertEqual(self.queue.status('a')['state'], 'running')
        self.now = 5
        successor = self.reopen()
        claim = successor.claim()
        self.assertEqual(claim.attempt, 2)
        self.assertEqual(successor.complete(claim)['mean']['numerator'], 5)


if __name__ == '__main__':
    unittest.main()
