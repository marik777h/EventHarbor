import argparse
import json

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
            output = q.list(args.state, args.limit)
        elif args.command == "show":
            output = q.get(args.id)
            if output is None:
                raise ValueError("job not found")
            output["history"] = q.history(args.id)
        elif args.command == "cancel":
            output = {"cancelled": q.cancel(args.id)}
        elif args.command == "ack":
            q.complete(args.id, args.token, json.loads(args.result))
            output = {"state": "succeeded"}
        elif args.command == "fail":
            output = {"state": q.fail(args.id, args.token, args.error)}
        else:
            output = {"lease_until": q.renew(args.id, args.token, lease_seconds=args.lease_seconds)}
        print(json.dumps(output, indent=2, allow_nan=False))
    except (ValueError, LeaseLost) as error:
        parser.exit(2, f"error: {error}\n")
    return 0
