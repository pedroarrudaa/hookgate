"""Command line: ``hookgate <command>``.

The database URL comes from ``--database-url`` or the ``HOOKGATE_DATABASE_URL`` environment
variable. Run ``hookgate <command> --help`` for each command's options.
"""

from __future__ import annotations

import argparse
import base64
import logging
import os
import secrets
import signal
import sys
import threading
from types import FrameType

from hookgate import db, signing, store
from hookgate.ingest import DEFAULT_MAX_BODY_BYTES, IngestApp
from hookgate.worker import Worker, WorkerConfig


def new_secret() -> str:
    return signing.SECRET_PREFIX + base64.b64encode(secrets.token_bytes(32)).decode()


def _cmd_migrate(args: argparse.Namespace) -> int:
    with db.connect(args.database_url) as conn:
        applied = db.migrate(conn)
    print("applied: " + ", ".join(applied) if applied else "database is up to date")
    return 0


def _cmd_add_source(args: argparse.Namespace) -> int:
    source_secrets = args.secret or [new_secret()]
    for s in source_secrets:
        signing.decode_secret(s)  # raises ValueError for a malformed secret
    with db.connect(args.database_url) as conn:
        store.create_source(conn, args.source_id, source_secrets)
    print(f"source {args.source_id}: POST /webhooks/{args.source_id}")
    if not args.secret:
        print(f"secret (give it to the sender): {source_secrets[0]}")
    return 0


def _cmd_add_destination(args: argparse.Namespace) -> int:
    signing_secret = args.signing_secret or new_secret()
    signing.decode_secret(signing_secret)
    with db.connect(args.database_url) as conn:
        destination_id = store.add_destination(
            conn, args.source_id, args.url, signing_secret, max_attempts=args.max_attempts
        )
    print(f"destination {destination_id}: {args.source_id} -> {args.url}")
    if not args.signing_secret:
        print(f"signing secret (give it to the receiver): {signing_secret}")
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    import waitress  # imported here so the other commands do not need it loaded

    connections = db.ThreadConnections(args.database_url)
    app = IngestApp(connections, max_body_bytes=args.max_body_bytes)
    logging.getLogger(__name__).info("ingest listening on http://%s:%d", args.host, args.port)
    try:
        waitress.serve(app, host=args.host, port=args.port, threads=args.threads)
    finally:
        connections.close_all()
    return 0


def _cmd_worker(args: argparse.Namespace) -> int:
    config = WorkerConfig(
        concurrency=args.concurrency,
        lease_seconds=args.lease_seconds,
        connect_timeout=args.connect_timeout,
        read_timeout=args.read_timeout,
        poll_interval=args.poll_interval,
    )
    stop = threading.Event()

    def request_stop(signum: int, frame: FrameType | None) -> None:
        logging.getLogger(__name__).info("stopping: finishing the requests in flight")
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    url = args.database_url
    Worker(lambda: db.connect(url), config).run(stop)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hookgate", description="A durable webhook gateway on PostgreSQL."
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("HOOKGATE_DATABASE_URL"),
        help="PostgreSQL URL (default: $HOOKGATE_DATABASE_URL)",
    )
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING"])
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("migrate", help="create or update the tables").set_defaults(func=_cmd_migrate)

    p = sub.add_parser("add-source", help="register a sender of webhooks")
    p.add_argument("source_id", help="lowercase letters, digits, - and _")
    p.add_argument(
        "--secret",
        action="append",
        help="whsec_... secret; repeat during a rotation (default: generate one)",
    )
    p.set_defaults(func=_cmd_add_source)

    p = sub.add_parser("add-destination", help="deliver a source's events to a URL")
    p.add_argument("source_id")
    p.add_argument("url")
    p.add_argument("--signing-secret", help="whsec_... secret (default: generate one)")
    p.add_argument("--max-attempts", type=int, default=12)
    p.set_defaults(func=_cmd_add_destination)

    p = sub.add_parser("serve", help="accept webhooks over HTTP")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--max-body-bytes", type=int, default=DEFAULT_MAX_BODY_BYTES)
    p.set_defaults(func=_cmd_serve)

    defaults = WorkerConfig()
    p = sub.add_parser("worker", help="deliver stored events to their destinations")
    p.add_argument("--concurrency", type=int, default=defaults.concurrency)
    p.add_argument("--lease-seconds", type=float, default=defaults.lease_seconds)
    p.add_argument("--connect-timeout", type=float, default=defaults.connect_timeout)
    p.add_argument("--read-timeout", type=float, default=defaults.read_timeout)
    p.add_argument("--poll-interval", type=float, default=defaults.poll_interval)
    p.set_defaults(func=_cmd_worker)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.database_url:
        parser.error("no database: pass --database-url or set HOOKGATE_DATABASE_URL")
    logging.basicConfig(
        level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    if args.log_level != "DEBUG":
        # httpx logs every request at INFO; the worker already logs each attempt's outcome.
        logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        code: int = args.func(args)
    except ValueError as exc:
        print(f"hookgate: {exc}", file=sys.stderr)
        return 1
    return code


if __name__ == "__main__":
    sys.exit(main())
