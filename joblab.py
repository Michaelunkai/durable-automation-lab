"""A local, lease-based SQLite job queue for synthetic sensor summaries."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from fractions import Fraction
import hashlib
import json
from pathlib import Path
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY,
    request_key TEXT NOT NULL UNIQUE,
    payload TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued', 'running', 'done', 'dead')),
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
    ready_at REAL NOT NULL,
    lease_until REAL,
    result TEXT,
    error TEXT,
    CHECK ((state = 'running') = (lease_until IS NOT NULL)),
    CHECK ((state = 'done') = (result IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (state, ready_at, id);
CREATE INDEX IF NOT EXISTS jobs_expiring ON jobs (state, lease_until);
"""


class KeyConflict(ValueError):
    """A request key was previously used with different inputs."""


class StaleClaim(RuntimeError):
    """The claim expired or another worker already took it over."""


@dataclass(frozen=True)
class Claim:
    id: int
    attempt: int
    payload: tuple[int, ...]


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def summarize(samples):
    """Return a deterministic summary; keep the mean exact as a rational number."""
    mean = Fraction(sum(samples), len(samples))
    return {
        'count': len(samples),
        'min': min(samples),
        'max': max(samples),
        'mean': {'numerator': mean.numerator, 'denominator': mean.denominator},
        'input_sha256': hashlib.sha256(canonical(samples).encode()).hexdigest(),
    }


class Queue:
    def __init__(self, path, *, clock=time.time):
        self.path = Path(path)
        self.clock = clock
        with self._connection() as db:
            db.executescript(SCHEMA)

    @contextmanager
    def _connection(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def _write(self):
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def submit(self, key, samples, *, max_attempts=3):
        if not isinstance(key, str) or not 1 <= len(key) <= 128 or not key.strip():
            raise ValueError('request key must contain 1 to 128 characters')
        if (not isinstance(samples, (list, tuple)) or not 1 <= len(samples) <= 10_000
                or any(type(sample) is not int or abs(sample) > 1_000_000
                       for sample in samples)):
            raise ValueError('expected 1 to 10,000 integer samples in [-1000000, 1000000]')
        if type(max_attempts) is not int or not 1 <= max_attempts <= 10:
            raise ValueError('max_attempts must be an integer in [1, 10]')
        payload = canonical(samples)
        with self._write() as db:
            existing = db.execute(
                'SELECT id, payload, max_attempts FROM jobs WHERE request_key = ?', (key,)
            ).fetchone()
            if existing:
                if (existing['payload'], existing['max_attempts']) != (payload, max_attempts):
                    raise KeyConflict('request key already belongs to different inputs')
                return existing['id']
            return db.execute(
                'INSERT INTO jobs (request_key, payload, max_attempts, ready_at) VALUES (?, ?, ?, ?)',
                (key, payload, max_attempts, self.clock()),
            ).lastrowid

    def claim(self, *, lease_seconds=30):
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError('lease_seconds must be an integer in [1, 3600]')
        with self._write() as db:
            now = self.clock()
            db.execute(
                """UPDATE jobs SET state = 'dead', lease_until = NULL, error = 'lease expired'
                   WHERE state = 'running' AND lease_until <= ? AND attempt >= max_attempts""",
                (now,),
            )
            db.execute(
                """UPDATE jobs SET state = 'queued', lease_until = NULL,
                       ready_at = lease_until, error = 'lease expired'
                   WHERE state = 'running' AND lease_until <= ?""",
                (now,),
            )
            row = db.execute(
                "SELECT id, payload, attempt FROM jobs WHERE state = 'queued' AND ready_at <= ? "
                'ORDER BY ready_at, id LIMIT 1', (now,),
            ).fetchone()
            if row is None:
                return None
            attempt = row['attempt'] + 1
            db.execute(
                "UPDATE jobs SET state = 'running', attempt = ?, lease_until = ? WHERE id = ?",
                (attempt, now + lease_seconds, row['id']),
            )
            return Claim(row['id'], attempt, tuple(json.loads(row['payload'])))

    def complete(self, claim):
        result = summarize(claim.payload)
        with self._write() as db:
            updated = db.execute(
                """UPDATE jobs SET state = 'done', result = ?, error = NULL, lease_until = NULL
                   WHERE id = ? AND state = 'running' AND attempt = ? AND lease_until > ?
                       AND payload = ?""",
                (canonical(result), claim.id, claim.attempt, self.clock(), canonical(claim.payload)),
            )
            if updated.rowcount != 1:
                raise StaleClaim('result rejected: claim is no longer current')
        return result

    def fail(self, claim):
        """Retry a failed claim after bounded backoff, or stop at its attempt limit."""
        with self._write() as db:
            now = self.clock()
            updated = db.execute(
                """UPDATE jobs SET state = CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'queued' END,
                       lease_until = NULL, ready_at = ?, error = 'worker reported failure'
                   WHERE id = ? AND state = 'running' AND attempt = ? AND lease_until > ?""",
                (now + min(60, 2 ** (claim.attempt - 1)), claim.id, claim.attempt, now),
            )
            if updated.rowcount != 1:
                raise StaleClaim('failure rejected: claim is no longer current')

    def status(self, key):
        with self._connection() as db:
            row = db.execute(
                'SELECT id, state, attempt, max_attempts, ready_at, lease_until, result, error '
                'FROM jobs WHERE request_key = ?', (key,),
            ).fetchone()
        if row is None:
            return None
        record = dict(row)
        if record['result'] is not None:
            record['result'] = json.loads(record['result'])
        return record


def demo(path):
    # The simulated clock demonstrates expiration without sleeping.
    now = 0
    queue = Queue(path, clock=lambda: now)
    job = queue.submit('synthetic-batch-001', [11, 14, 10, 16])
    assert queue.submit('synthetic-batch-001', [11, 14, 10, 16]) == job
    print(f'1. Duplicate submission returned job {job}.')
    abandoned = queue.claim(lease_seconds=5)
    summarize(abandoned.payload)  # Computed, but the simulated worker never commits.
    print(f'2. Worker stopped before commit on attempt {abandoned.attempt}.')
    now = 5
    restarted = Queue(path, clock=lambda: now)
    recovered = restarted.claim(lease_seconds=5)
    print(f'3. Restarted worker reclaimed the job on attempt {recovered.attempt}.')
    try:
        queue.complete(abandoned)
    except StaleClaim:
        print('4. Late result from old worker was rejected.')
    else:
        raise AssertionError('old worker unexpectedly completed the job')
    result = restarted.complete(recovered)
    print(f"5. Final state: {restarted.status('synthetic-batch-001')['state']}.")
    print(json.dumps(result, indent=2, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=Path('joblab.sqlite3'))
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('demo', help='simulate a crash and recovery in a fresh database')
    submit = commands.add_parser('submit', help='enqueue a synthetic sensor batch')
    submit.add_argument('key')
    submit.add_argument('samples', type=int, nargs='+')
    commands.add_parser('work-once', help='claim and finish one eligible job')
    status = commands.add_parser('status', help='show the persisted state of a request')
    status.add_argument('key')
    args = parser.parse_args()
    try:
        if args.command == 'demo':
            # Reserve without clobbering existing data, including empty files.
            with args.db.open('xb'):
                pass
            demo(args.db)
            return
        queue = Queue(args.db)
        if args.command == 'submit':
            output = {'job_id': queue.submit(args.key, args.samples)}
        elif args.command == 'status':
            output = queue.status(args.key)
            if output is None:
                parser.exit(1, 'request key not found\n')
        else:
            claim = queue.claim()
            output = {'state': 'idle'} if claim is None else {
                'state': 'done', 'job_id': claim.id, 'result': queue.complete(claim),
            }
        print(canonical(output))
    except (OSError, sqlite3.Error, ValueError, StaleClaim) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
