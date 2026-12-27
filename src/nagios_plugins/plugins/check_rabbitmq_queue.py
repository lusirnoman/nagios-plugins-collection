#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 lusirnoman
# SPDX-License-Identifier: Apache-2.0
"""Monitor RabbitMQ queue depth and consumers through the management API."""

from __future__ import annotations

import argparse
from urllib.parse import quote

import httpx

from nagios_plugins.base import CheckResult, NagiosPlugin, PerfData, Status, threshold_check
from nagios_plugins.services import http


def _minimum(text: str) -> int:
    """Parse a non-negative minimum consumer count."""
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("expected a non-negative consumer count")
    return value


class CheckRabbitMQQueue(NagiosPlugin):
    """Monitor RabbitMQ queue depth and consumers through the management API."""

    threshold_metric = "ready messages (ready plus unacknowledged with --total)"

    def __init__(self) -> None:
        """Register the management endpoint, queue and shared HTTP options."""
        super().__init__()
        self.parser.add_argument("--server", required=True, help="RabbitMQ management base URL")
        self.parser.add_argument("--vhost", default="/", help="Virtual host (default: /)")
        self.parser.add_argument("--queue", required=True, help="Queue name")
        self.parser.add_argument(
            "--total", action="store_true", help="Include unacknowledged messages in depth"
        )
        self.parser.add_argument(
            "--min-consumers",
            type=_minimum,
            nargs="?",
            const=1,
            default=0,
            metavar="N",
            help="CRITICAL below N consumers (one if N is omitted, disabled by default)",
        )
        http.add_http_arguments(self.parser, env_prefix="CHECK_RABBITMQ_QUEUE")

    def check(self, args: argparse.Namespace) -> CheckResult:
        """Threshold the selected depth and require the configured minimum consumers."""
        vhost = quote(args.vhost, safe="")
        queue = quote(args.queue, safe="")
        url = f"{args.server.rstrip('/')}/api/queues/{vhost}/{queue}"
        try:
            with http.client(args) as client:
                response = client.get(url)
            response.raise_for_status()
        except httpx.HTTPError as error:
            return CheckResult(Status.UNKNOWN, http.describe_error(error))

        try:
            data = response.json()
            ready = data["messages_ready"]
            unacked = data["messages_unacknowledged"]
            consumers = data["consumers"]
        except (KeyError, TypeError, ValueError):
            return CheckResult(Status.UNKNOWN, "Missing or malformed RabbitMQ queue data")
        if any(type(count) is not int or count < 0 for count in (ready, unacked, consumers)):
            return CheckResult(Status.UNKNOWN, "Invalid RabbitMQ queue counts")

        depth = ready + unacked if args.total else ready
        status = threshold_check(depth, args.warning, args.critical)
        if consumers < args.min_consumers:
            status = Status.CRITICAL
        minimum = f"{args.min_consumers}:" if args.min_consumers else None
        metrics = {
            "ready": PerfData(ready, minimum=0),
            "unacked": PerfData(unacked, minimum=0),
            "consumers": PerfData(consumers, critical=minimum, minimum=0),
        }
        metrics["total" if args.total else "ready"] = PerfData(
            depth, warning=args.warning, critical=args.critical, minimum=0
        )
        message = f"ready={ready} unacked={unacked} consumers={consumers}"
        if args.total:
            message += f" total={depth}"
        if args.min_consumers:
            message += f" (minimum consumers={args.min_consumers})"
        return CheckResult(status, message, metrics=metrics)


def main() -> int:
    """Run the installed command and return its Nagios status code."""
    return CheckRabbitMQQueue().run()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
