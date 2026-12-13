"""Start one loopback proxy or one independent synthetic upstream."""

import argparse
import json
import os
import socket
import sys
from pathlib import Path
from urllib.parse import urlsplit

import uvicorn

from .models import UPSTREAM_IDS, Membership
from .proxy import create_proxy
from .upstream import create_upstream


def checked_fd(descriptor):
    if type(descriptor) is not int or descriptor < 3:
        raise ValueError("inherited FD must be an integer of at least 3")
    duplicate = os.dup(descriptor)
    try:
        listener = socket.socket(fileno=duplicate)
    except BaseException:
        os.close(duplicate)
        raise
    try:
        if (
            listener.family != socket.AF_INET
            or listener.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM
        ):
            raise ValueError("FD must be an IPv4 TCP socket")
        address = listener.getsockname()
        if address[0] != "127.0.0.1" or not 1 <= address[1] <= 65535:
            raise ValueError("FD must be bound to an IPv4 loopback port")
        listener.listen(32)
        return listener
    except BaseException:
        listener.close()
        raise


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    for name in ("upstream", "proxy"):
        command = commands.add_parser(name)
        binding = command.add_mutually_exclusive_group()
        binding.add_argument("--port", type=int)
        binding.add_argument("--fd", type=int)
        if name == "upstream":
            command.add_argument("--upstream-id", choices=UPSTREAM_IDS, required=True)
            command.add_argument("--slow-ms", type=int, default=1000)
        else:
            command.add_argument("--upstreams", type=Path, required=True)
            command.add_argument("--request-timeout-ms", type=int, default=500)
            command.add_argument("--probe-timeout-ms", type=int, default=200)
            command.add_argument("--health-interval-ms", type=int, default=200)
    return root


def main(argv=None):
    args = parser().parse_args(argv)
    listener = None
    try:
        if args.fd is not None:
            listener = checked_fd(args.fd)
        port = args.port if args.port is not None else (18040 if args.command == "proxy" else 18041)
        if not 1 <= port <= 65535:
            raise ValueError("port must be between 1 and 65535")
        actual_port = listener.getsockname()[1] if listener is not None else port
        if args.command == "upstream":
            app = create_upstream(args.upstream_id, slow_ms=args.slow_ms)
        else:
            membership = Membership.from_manifest(args.upstreams)
            if actual_port in {urlsplit(value).port for value in membership.endpoints.values()}:
                raise ValueError("proxy cannot target its own listener")
            app = create_proxy(
                membership,
                request_timeout_ms=args.request_timeout_ms,
                probe_timeout_ms=args.probe_timeout_ms,
                health_interval_ms=args.health_interval_ms,
            )
        uvicorn.run(
            app,
            host="127.0.0.1",
            port=port,
            fd=listener.fileno() if listener is not None else None,
            workers=1,
            loop="asyncio",
            http="h11",
            ws="none",
            limit_concurrency=32,
            backlog=32,
            timeout_keep_alive=2,
            timeout_graceful_shutdown=3,
            h11_max_incomplete_event_size=16384,
            access_log=False,
        )
        return 0
    except (ValueError, OSError) as error:
        print(
            json.dumps({"error": {"code": "invalid_configuration", "message": str(error)[:300]}}),
            file=sys.stderr,
        )
        return 2
    finally:
        if listener is not None:
            listener.close()


if __name__ == "__main__":
    raise SystemExit(main())
