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

`Worker.run(stop_event, poll_interval=0.5)` runs registered handlers until a threading event is set and returns the number of processed attempts (including handled failures). Idle waits wake immediately on stop. An in-flight handler finishes normally with lease renewal before the loop exits; queued jobs are left untouched. The example worker wires SIGINT/SIGTERM to that event instead of interrupting the handler. This is cooperative draining, not a hard shutdown deadline: blocked handlers cannot be forcibly stopped. A stop racing with a claim can allow that one claim to finish. Storage and lease-loss exceptions propagate to the process supervisor instead of being retried in a tight loop. Poll intervals must be finite, positive and within the platform's threading timeout limit.

Scheduling validates both durations and the injected clock before persisting timestamps. Non-finite clock values and sums that overflow to infinity raise `ValueError`; the transaction leaves jobs and attempt history unchanged. Numeric duration inputs must be ordinary integers or floats, excluding booleans. This prevents permanently delayed jobs and unexpiring leases caused by invalid arithmetic; it does not protect against finite wall-clock jumps.

- Higher priorities run first; delayed jobs cannot run until due. Workers can filter by handler kind.
- A repeated idempotency key returns its existing ID when kind, payload, priority and maximum attempts match. Different values raise `IdempotencyConflict`. A repeated request does not reschedule an existing job; its original delay remains in effect.
- Claims increment attempts. Failures wait 1, 2, 4, ... seconds, capped at 300 seconds. A crashed worker's expired lease is reclaimed by the next claim without this explicit-failure delay.
- Exhausted jobs become `dead`; queued jobs can be cancelled. Lease expiry is processed lazily during claims. A `running` row can therefore have an expired timestamp until the next claim.
- `complete`, `fail`, and `renew` require the current unexpired token. Renewal never shortens a lease. An old worker cannot acknowledge a reclaimed job.
- Payloads/results are JSON up to 1 MiB each. Each attempt budget allows 1–100 attempts; explicit dead-job retry starts a new budget. History is kept across restarts. There is no automatic retention yet; monitor database growth.
- The database uses local wall-clock timestamps. Avoid large clock jumps. Use a local disk, not a network filesystem. Queue files, lease tokens, job data and results should be restricted to trusted operators.

Manual operations are available through `claim`, `ack`, `fail`, `renew`, and `cancel`; use `eventharbor COMMAND --help`. The claim response includes the token needed for subsequent operations. Handler exceptions persist only their type to reduce accidental credential exposure; manually supplied error strings are stored as given.

CLI database failures write one generic error to stderr with no success JSON or traceback. SQLite busy/locked errors, including extended result codes, exit with status 75; other SQLite errors exit with status 1. Input and lease errors retain status 2. Database error text, paths and SQL are omitted. SQLite may wait up to the configured 10-second busy timeout first. No command is retried automatically: an error does not prove a mutation was not committed. Inspect state and reuse an enqueue idempotency key before retrying. Python queue and worker methods continue to raise their original storage exceptions.

## Verify

```sh
python -m unittest discover -s tests -v
```

Tests cover simultaneous workers and enqueue requests, delayed/priority dispatch, stale-token fencing, lease renewal, retries, dead jobs, cancellation, restart persistence, a long-running handler, and a real CLI round trip. CI runs on Linux and Windows with Python 3.11 and 3.13.

## Next steps

- Retention scheduling and operational metrics.
- Metrics and a read-only operator dashboard.
- Per-kind worker throughput and latency metrics.

External side effects cannot be made exactly-once by a SQLite transaction alone.

Worker configuration is validated before claiming any job: handler names must be valid kinds mapped to callables, and leases must be finite and within the platform timeout limit. Unserializable handler results (including excessively nested JSON) fail the attempt through normal retry/dead-job handling rather than stranding the lease.

Workers accept 1 to 500 distinct handler kinds, matching the queue's claim-filter limit. Larger registries fail during construction instead of producing an unusable worker that fails on its first claim. Each worker copies the supplied mapping; later changes to that mapping do not change its registered handlers. Split larger registries across workers with explicit subsets.

## Explicit dead-job retry

Use `eventharbor retry JOB_ID --delay 60` or `Queue.retry_dead(job_id, delay=60)` after investigating a dead job. This is a mutating operation: a worker may execute its external side effects again. It accepts only existing dead jobs; queued, running, cancelled and succeeded jobs are rejected. An expired running lease must first be processed by normal claiming before the job can qualify as dead.

Retry keeps the job ID, payload, kind, priority, idempotency key and maximum-attempts policy. It resets the current attempt counter to zero, clears terminal/error/result/lease fields and schedules a fresh attempt budget. Previous attempts stay in history. A transactional audit records the retry time, due time, previous attempt count and previous error; `show` includes `retries`, and the library exposes `retry_history(job_id)`. Concurrent retry requests cannot reset the same dead job twice. Old lease tokens remain invalid.

Manual retries can be requested repeatedly across failed budgets, so total attempt/audit history is no longer bounded by one max-attempts value. Monitor database growth and restrict retry access to trusted operators. Retention deletes retry audit rows in the same transaction as attempts and the terminal job; its report still counts jobs and attempts, not audit rows. A batch bounds job count, not total historical rows after manual retries.

## Queue health

Use `eventharbor page --state queued --limit 50` or `Queue.page(state="queued", limit=50)` to browse beyond the first list batch. The JSON object contains `jobs` and `next_cursor`; pass a non-null cursor as `--cursor TOKEN` (or `cursor=token`) with the same state filter until it is null. Limits are 1–200 and may change between calls. Pages always contain the same metadata fields as `list --summary`, without payloads, results, errors, idempotency keys or lease tokens. Ordinary `list` output is unchanged.

Pages order by creation time descending and job ID ascending, including timestamp ties. A cursor remains usable after its boundary job is deleted. This is live navigation: newer inserts ahead of the boundary are omitted, older inserts may appear, and jobs changing state can enter or leave a filtered traversal. It is not a frozen export or a processing order. Reading a page never claims jobs or reclaims expired leases. Cursors encode timestamps, IDs and the state filter; they are not credentials and must be treated as potentially sensitive metadata. Invalid, oversized and mismatched-filter cursors raise `ValueError` (CLI status 2). Opening an existing database adds pagination indexes through normal initialization.

For inspection without loading job bodies, run `eventharbor list --summary --state queued --limit 50` or `Queue.list(state="queued", limit=50, summary=True)`. Summary rows contain only job ID, kind, state, priority, creation/availability timestamps, attempt counts, lease expiry and terminal timestamp. The query projects these columns directly; it does not fetch/decode payloads, results, errors, idempotency keys or lease tokens. Filtering, ordering and the 1–200 row limit match ordinary listing, whose default full-detail output is unchanged. IDs and kind names can themselves contain business information, so summary is an operator convenience rather than an anonymization or authorization boundary.

Use `eventharbor stats --kind email` or `Queue.stats(kind="email")` to scope every count and timing value to one exact, case-sensitive job kind. Unfiltered calls retain their existing response shape. Unknown kinds return zero counts and null availability/age. Names follow enqueue validation (1–128 characters, not whitespace-only); SQL-like text is treated as an ordinary bound value. A kind index is added when the database opens, improving selective lookups; aggregate work is still proportional to matching jobs. This provides per-kind backlog visibility, not throughput or completion-latency measurement.

Python `claim(kinds=...)` and `prune(states=...)` accept nonempty iterables of names, including generators. Plain strings/bytes are rejected rather than interpreted as individual characters. Up to 500 entries are accepted; validation consumes at most 501 to detect oversized iterables. Duplicates are removed after validation. Invalid filters fail before queue maintenance or claiming. Use `kinds=None` to select all job kinds. CLI repeatable options continue to supply lists.

Run `eventharbor stats` (or `Queue.stats()`) for a JSON summary: total jobs, counts by state, ready and delayed queued jobs, expired running leases, earliest queued availability and oldest ready-job age in seconds. Empty timestamps/ages are null. The response includes the observation timestamp but no job payloads, results, errors, IDs or lease tokens.

One aggregate SELECT reads a consistent snapshot; the operation never claims jobs or reclaims expired leases. Expired leases remain in the running count until a worker claims again; the expired count is a subset, not an additional state. Ready jobs include `available_at == observed_at`; delayed jobs are strictly later. Age measures time since availability, not creation. All times use the queue's wall clock. The query scans queue metadata and is intended for periodic operational checks, not per-request high-frequency polling. As with all CLI commands, opening the database can perform its normal schema initialization/migration.

## Terminal-job retention

Run `eventharbor prune --older-than-hours 168` to preview one batch. Add `--apply` to delete it, `--batch-size 500` to change the batch (1–1000), and optionally `--state succeeded` (repeatable) to select terminal states. The JSON report counts jobs and attempts in that batch, not the entire backlog. Repeat explicitly until the report contains zero jobs; previews and apply runs can differ as the queue changes.

The Python API `Queue.prune(before, dry_run=True)` requires an ordinary finite integer or float Unix timestamp and an actual boolean for `dry_run`. Only `dry_run=False` authorizes deletion; values such as `None`, `0`, empty containers and strings raise `ValueError` before opening a database connection. Negative finite timestamps are valid. Invalid cutoffs, including booleans and integers too large to represent as a timestamp, are rejected through the same error path.

Retention uses `terminal_at`, recorded on success, final failure, cancellation or discovery of a final expired lease. Queued and running jobs are never deleted. Selection and deletion of audit rows, attempts and jobs share a write transaction, serializing against claims. Each call bounds the number of jobs; manual retries can accumulate multiple attempt budgets per job.

Opening an older database adds the nullable timestamp column transactionally. Old terminal jobs with unknown completion times are preserved rather than guessing their age. Back up the database before upgrading; do not run old and new program versions concurrently during migration. Deletion frees idempotency keys, ending their deduplication window. SQLite may retain freed pages and WAL space: pruning is neither secure erasure nor automatic file shrinking. Restrict maintenance to trusted operators.
