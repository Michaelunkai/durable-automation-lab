# Durable Automation Lab

**Can an automation recover after a worker dies without saving the same result twice?** This lab shows one answer using Python, SQLite, and synthetic sensor batches. Run the demo locally to watch an expired job get picked up by a replacement worker and see the late result from the first worker get rejected.

## Try it in one minute

Requires Python 3.10+ with SQLite support. No dependencies, credentials, or network access are needed to run the lab after downloading the source.

```sh
python3 joblab.py --db demo.sqlite3 demo
python3 -m unittest -v
```

Use a fresh database filename each time you run `demo`. The command refuses to overwrite an existing file. On Windows, use `py -3` in place of `python3` if needed.

```text
1. Duplicate submission returned job 1.
2. Worker stopped before commit on attempt 1.
3. Restarted worker reclaimed the job on attempt 2.
4. Late result from old worker was rejected.
5. Final state: done.
```

The result includes the sample count, min and max, exact mean, and input digest. The demo advances a simulated clock so you don't have to wait for a lease to expire. The tests separately launch and abruptly exit a worker process, then confirm that another worker can finish its job.

## What makes recovery safe?

| Failure | What the lab does |
| --- | --- |
| Submitter retries after losing a response | Same key and inputs return the original job ID, even after completion. Same key and different inputs fail instead of overwriting the old job. |
| Worker stops before the result is saved | The next worker poll reclaims expired work if attempts remain. The same calculation may run again. |
| Old worker returns after expiration | Completion must match the current attempt number and an unexpired lease. An old worker cannot save a result over the replacement worker's claim. |
| Worker reports a failure | Retries wait for exponential backoff, capped at 60 seconds. Once attempts run out, the job stops in `dead` with an error. |
| Several workers poll at once | SQLite serializes the short write transactions. Workers on the same database cannot obtain the same attempt. |

Jobs move from `queued` to `running` to `done`. Failed or expired claims return to `queued` or stop in `dead`. The database stores the result and the `done` state in one transaction, so there is no gap between persisting a result and marking the job complete.

### Drive it with separate commands

```sh
python3 joblab.py --db queue.sqlite3 submit batch-01 11 14 10 16
python3 joblab.py --db queue.sqlite3 work-once
python3 joblab.py --db queue.sqlite3 status batch-01
```

Submitting the same command twice returns the same job ID. Run `work-once` again after success and it reports `idle` unless another job is eligible.

## Scope

This is a standalone portfolio example, not a client project or an existing production deployment. It runs on one host using a local database file and a pure calculation. Lease decisions use the host wall clock. There is no background worker, heartbeat, remote database, authentication, or job retention policy. The queue allows retries and guarantees at most one committed result per job in its database, not exactly-once execution. An external side effect such as sending a message would need a separate design, including idempotency at the receiving system.

The source is provided for portfolio review. No additional reuse license is granted.

[Michael Fedorovsky | Business automation services](https://fedorovsky-automation.pages.dev)
