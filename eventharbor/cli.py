import argparse
import json
import math
import sqlite3

from .queue import LeaseLost, Queue


def main(argv=None):
    parser = argparse.ArgumentParser(description="Manage a durable local job queue")
    parser.add_argument("--db", default="eventharbor.db")
    commands = parser.add_subparsers(dest="command", required=True)
    put = commands.add_parser("enqueue")
    put.add_argument("kind")
    put.add_argument("payload", help="JSON value")
    put.add_argument("--key")
    put.add_argument("--delay", type=float, default=0)
    put.add_argument("--priority", type=int, default=0)
    put.add_argument("--max-attempts", type=int, default=3)
    take = commands.add_parser("claim")
    take.add_argument("--lease-seconds", type=float, default=30)
    take.add_argument("--kind", action="append", dest="kinds")
    listing = commands.add_parser("list")
    listing.add_argument("--state")
    listing.add_argument("--limit", type=int, default=50)
    listing.add_argument("--summary", action="store_true", help="omit payloads, results, errors and lease tokens")
    page = commands.add_parser("page", help="browse job metadata with a continuation cursor")
    page.add_argument("--state")
    page.add_argument("--limit", type=int, default=50)
    page.add_argument("--cursor", help="next_cursor from a previous page with the same state filter")
    stats = commands.add_parser("stats", help="inspect aggregate queue health without claiming jobs")
    stats.add_argument("--kind", help="restrict counts and timing to one exact job kind")
    retry = commands.add_parser("retry", help="explicitly requeue a dead job with a new attempt budget")
    retry.add_argument("id")
    retry.add_argument("--delay", type=float, default=0)
    prune = commands.add_parser("prune", help="preview one batch of old terminal jobs")
    prune.add_argument("--older-than-hours", type=float, required=True)
    prune.add_argument("--state", action="append", dest="states", choices=["succeeded", "dead", "cancelled"])
    prune.add_argument("--batch-size", type=int, default=100)
    prune.add_argument("--apply", action="store_true")
    for name in ("show", "cancel"):
        commands.add_parser(name).add_argument("id")
    for name in ("ack", "fail", "renew"):
        command = commands.add_parser(name)
        command.add_argument("id")
        command.add_argument("token")
        if name == "ack":
            command.add_argument("--result", default="null")
        elif name == "fail":
            command.add_argument("--error", default="operator-reported failure")
        else:
            command.add_argument("--lease-seconds", type=float, default=30)
    args = parser.parse_args(argv)
    try:
        q = Queue(args.db)
        if args.command == "enqueue":
            output = {"id": q.enqueue(args.kind, json.loads(args.payload), key=args.key, delay=args.delay,
                                      priority=args.priority, max_attempts=args.max_attempts)}
        elif args.command == "claim":
            output = q.claim(lease_seconds=args.lease_seconds, kinds=args.kinds)
        elif args.command == "list":
            output = q.list(args.state, args.limit, summary=args.summary)
        elif args.command == "page":
            output = q.page(state=args.state, limit=args.limit, cursor=args.cursor)
        elif args.command == "stats":
            output = q.stats(kind=args.kind)
        elif args.command == "show":
            output = q.get(args.id)
            if output is None:
                raise ValueError("job not found")
            output["history"] = q.history(args.id)
            output["retries"] = q.retry_history(args.id)
        elif args.command == "cancel":
            output = {"cancelled": q.cancel(args.id)}
        elif args.command == "retry":
            output = {"id": q.retry_dead(args.id, delay=args.delay), "state": "queued"}
        elif args.command == "ack":
            q.complete(args.id, args.token, json.loads(args.result))
            output = {"state": "succeeded"}
        elif args.command == "fail":
            output = {"state": q.fail(args.id, args.token, args.error)}
        elif args.command == "prune":
            if not math.isfinite(args.older_than_hours) or args.older_than_hours <= 0:
                raise ValueError("age must be positive and finite")
            output = q.prune(q.clock() - args.older_than_hours * 3600,
                             states=args.states or ("succeeded", "dead", "cancelled"),
                             batch_size=args.batch_size, dry_run=not args.apply)
        else:
            output = {"lease_until": q.renew(args.id, args.token, lease_seconds=args.lease_seconds)}
        print(json.dumps(output, indent=2, allow_nan=False))
    except sqlite3.Error as error:
        code = getattr(error, "sqlite_errorcode", None)
        if isinstance(code, int) and (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            parser.exit(75, "error: database is busy or locked; inspect state before retrying\n")
        parser.exit(1, "error: database operation failed; check database access and integrity\n")
    except (ValueError, LeaseLost) as error:
        parser.exit(2, f"error: {error}\n")
    return 0
