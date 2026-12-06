# EventHarbor

A small durable job queue for Python applications that need reliable background work without a separate queue server.

This is a new implementation started on December 6, 2026. It does not claim to restore the earlier unavailable EventHarbor sources.

## Design

Jobs and attempts live in SQLite. Workers claim due jobs under a write transaction and receive expiring lease tokens. Completion, failure, and renewal require the current token, preventing an old worker from acknowledging a job after another worker has reclaimed it.

Delivery is **at least once**. Handlers must make external side effects idempotent. Retries use capped exponential backoff; jobs exhaust a bounded number of attempts before entering the dead state. Idempotency keys deduplicate enqueue requests.

## Scope

Python 3.11+, no third-party runtime dependencies, and a database on a local disk. Suitable for a small service or developer tool. SQLite's single-writer model is a deliberate limit; do not use this as a distributed queue over a network filesystem.

The library, CLI, worker example, and regression tests are introduced through a feature pull request. Development history reflects actual work rather than reconstructed activity.
