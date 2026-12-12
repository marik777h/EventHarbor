# EventHarbor

A small durable job queue for Python applications that need reliable background work without a separate queue server.

## Design

Jobs and attempts live in SQLite. Workers claim due jobs under a write transaction and receive expiring lease tokens. Completion, failure, and renewal require the current token, preventing an old worker from acknowledging a job after another worker has reclaimed it.

Delivery is **at least once**. Handlers must make external side effects idempotent. Retries use capped exponential backoff; jobs exhaust a bounded number of attempts before entering the dead state. Idempotency keys deduplicate enqueue requests.

## Scope

Python 3.11+, no third-party runtime dependencies, and a database on a local disk. Suitable for a small service or developer tool. SQLite's single-writer model is a deliberate limit; do not use this as a distributed queue over a network filesystem.

## Try it

```sh
python -m pip install .
eventharbor enqueue summarize '{"values":[3,5,8]}' --key example-1
python examples/worker.py
```

Use a second terminal to inspect completion:

```sh
eventharbor list --state succeeded
eventharbor show JOB_ID
```

PowerShell also accepts a single-quoted JSON argument; on older native-command argument handling, use the Python API below instead. Every command accepts `--db PATH` **before** its subcommand. The example worker reads `eventharbor.db` in the current directory and registers only the `summarize` handler. It never evaluates payloads as code.

## Python API

```python
from eventharbor import Queue, Worker

queue = Queue("jobs.db")
job_id = queue.enqueue("sum", {"values": [3, 5, 8]}, key="order-123", max_attempts=3)
worker = Worker(queue, {"sum": lambda payload: sum(payload["values"])})
worker.run_once()
assert queue.get(job_id)["result"] == 16
```

Handlers run synchronously in the worker's calling thread. A companion thread renews the lease while a long handler executes. If renewal fails, the worker refuses to acknowledge completion; the handler itself cannot be forcibly stopped. Make side effects idempotent and supervise worker processes externally. There is no hard job timeout or network API in this version.

## Queue behavior

- Higher priorities run first; delayed jobs cannot run until due. Workers can filter by handler kind.
- A repeated idempotency key returns its existing ID when kind, payload, priority and maximum attempts match. Different values raise `IdempotencyConflict`. A repeated request does not reschedule an existing job; its original delay remains in effect.
- Claims increment attempts. Failures wait 1, 2, 4, ... seconds, capped at 300 seconds. A crashed worker's expired lease is reclaimed by the next claim without this explicit-failure delay.
- Exhausted jobs become `dead`; queued jobs can be cancelled. Lease expiry is processed lazily during claims. A `running` row can therefore have an expired timestamp until the next claim.
- `complete`, `fail`, and `renew` require the current unexpired token. Renewal never shortens a lease. An old worker cannot acknowledge a reclaimed job.
- Payloads/results are JSON up to 1 MiB each. Each job allows 1–100 attempts. History is kept across restarts. There is no automatic retention yet; monitor database growth.
- The database uses local wall-clock timestamps. Avoid large clock jumps. Use a local disk, not a network filesystem. Queue files, lease tokens, job data and results should be restricted to trusted operators.

Manual operations are available through `claim`, `ack`, `fail`, `renew`, and `cancel`; use `eventharbor COMMAND --help`. The claim response includes the token needed for subsequent operations. Handler exceptions persist only their type to reduce accidental credential exposure; manually supplied error strings are stored as given.

## Verify

```sh
python -m unittest discover -s tests -v
```

Tests cover simultaneous workers and enqueue requests, delayed/priority dispatch, stale-token fencing, lease renewal, retries, dead jobs, cancellation, restart persistence, a long-running handler, and a real CLI round trip. CI runs on Linux and Windows with Python 3.11 and 3.13.

## Next steps

- Retention scheduling and operational metrics.
- Metrics and a read-only operator dashboard.
- Dead-job retry with a separate retry audit trail.

External side effects cannot be made exactly-once by a SQLite transaction alone.

Worker configuration is validated before claiming any job: handler names must be valid kinds mapped to callables, and leases must be finite and within the platform timeout limit. Unserializable handler results (including excessively nested JSON) fail the attempt through normal retry/dead-job handling rather than stranding the lease.

## Queue health

Python `claim(kinds=...)` and `prune(states=...)` accept nonempty iterables of names, including generators. Plain strings/bytes are rejected rather than interpreted as individual characters. At most 500 entries are consumed (duplicates are removed after validation); invalid filters fail before queue maintenance or claiming. Use `kinds=None` to select all job kinds. CLI repeatable options continue to supply lists.

Run `eventharbor stats` (or `Queue.stats()`) for a JSON summary: total jobs, counts by state, ready and delayed queued jobs, expired running leases, earliest queued availability and oldest ready-job age in seconds. Empty timestamps/ages are null. The response includes the observation timestamp but no job payloads, results, errors, IDs or lease tokens.

One aggregate SELECT reads a consistent snapshot; the operation never claims jobs or reclaims expired leases. Expired leases remain in the running count until a worker claims again; the expired count is a subset, not an additional state. Ready jobs include `available_at == observed_at`; delayed jobs are strictly later. Age measures time since availability, not creation. All times use the queue's wall clock. The query scans queue metadata and is intended for periodic operational checks, not per-request high-frequency polling. As with all CLI commands, opening the database can perform its normal schema initialization/migration.

## Terminal-job retention

Run `eventharbor prune --older-than-hours 168` to preview one batch. Add `--apply` to delete it, `--batch-size 500` to change the batch (1–1000), and optionally `--state succeeded` (repeatable) to select terminal states. The JSON report counts jobs and attempts in that batch, not the entire backlog. Repeat explicitly until the report contains zero jobs; previews and apply runs can differ as the queue changes.

Retention uses `terminal_at`, recorded on success, final failure, cancellation or discovery of a final expired lease. Queued and running jobs are never deleted. Selection and deletion of attempts and jobs share a write transaction, serializing against claims. Each call bounds the number of jobs; attempts per job remain bounded by the queue's maximum-attempts setting.

Opening an older database adds the nullable timestamp column transactionally. Old terminal jobs with unknown completion times are preserved rather than guessing their age. Back up the database before upgrading; do not run old and new program versions concurrently during migration. Deletion frees idempotency keys, ending their deduplication window. SQLite may retain freed pages and WAL space: pruning is neither secure erasure nor automatic file shrinking. Restrict maintenance to trusted operators.
