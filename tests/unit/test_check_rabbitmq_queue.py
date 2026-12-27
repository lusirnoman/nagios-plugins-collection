# SPDX-FileCopyrightText: 2026 lusirnoman
# SPDX-License-Identifier: Apache-2.0
"""RabbitMQ management API checks against a fake HTTP transport."""

import httpx
import pytest

from nagios_plugins.base import Status
from nagios_plugins.plugins.check_rabbitmq_queue import CheckRabbitMQQueue
from tests.fakes import FakeHttpBackend

ARGS = ["--server", "https://broker.example/", "--queue", "jobs", "-w", "10", "-c", "20"]
COUNTS = {"messages_ready": 10, "messages_unacknowledged": 15, "consumers": 2}


def _run(backend: FakeHttpBackend, response: httpx.Response, *args: str) -> int:
    backend.reply(response)
    return CheckRabbitMQQueue().run([*ARGS, *args])


@pytest.mark.parametrize(
    "ready,expected", [(10, Status.OK), (11, Status.WARNING), (21, Status.CRITICAL)]
)
def test_ready_depth_and_perfdata(
    http_backend: FakeHttpBackend, capsys: pytest.CaptureFixture[str], ready: int, expected: Status
) -> None:
    response = httpx.Response(200, json={**COUNTS, "messages_ready": ready})
    assert _run(http_backend, response) == expected.value
    assert http_backend.requests[0].url.raw_path == b"/api/queues/%2F/jobs"
    perfdata = capsys.readouterr().out.split("|")[1]
    assert f"ready={ready};10;20" in perfdata
    assert "unacked=15" in perfdata
    assert "consumers=2" in perfdata


def test_total_depth_and_encoded_path(
    http_backend: FakeHttpBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    args = ["--total", "--vhost", "a/b", "--queue", "one two#?"]
    assert _run(http_backend, httpx.Response(200, json=COUNTS), *args) == Status.CRITICAL.value
    assert http_backend.requests[0].url.raw_path == b"/api/queues/a%2Fb/one%20two%23%3F"
    perfdata = capsys.readouterr().out.split("|")[1]
    assert "total=25;10;20" in perfdata
    assert "ready=10;10;20" not in perfdata


@pytest.mark.parametrize(
    "count,options,expected",
    [
        (0, [], Status.OK),
        (0, ["--min-consumers"], Status.CRITICAL),
        (1, ["--min-consumers", "2"], Status.CRITICAL),
        (2, ["--min-consumers", "2"], Status.OK),
    ],
)
def test_minimum_consumers(
    http_backend: FakeHttpBackend, count: int, options: list[str], expected: Status
) -> None:
    response = httpx.Response(200, json={**COUNTS, "consumers": count})
    assert _run(http_backend, response, *options) == expected.value


@pytest.mark.parametrize("status", [401, 403, 404])
def test_http_errors_hide_credentials(
    http_backend: FakeHttpBackend,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    secret = "test-only-password"
    monkeypatch.setenv("CHECK_RABBITMQ_QUEUE_PASSWORD", secret)
    response = httpx.Response(status, text=secret)
    assert _run(http_backend, response, "--username", "monitor") == Status.UNKNOWN.value
    assert http_backend.requests[0].headers["authorization"].startswith("Basic ")
    out, err = capsys.readouterr()
    assert str(status) in out
    assert secret not in out + err


@pytest.mark.parametrize(
    "data",
    [
        [],
        {},
        {**COUNTS, "consumers": False},
        {**COUNTS, "messages_ready": -1},
        {**COUNTS, "messages_unacknowledged": "5"},
    ],
)
def test_invalid_counts_are_unknown(http_backend: FakeHttpBackend, data: object) -> None:
    assert _run(http_backend, httpx.Response(200, json=data)) == Status.UNKNOWN.value


def test_response_size_limit(http_backend: FakeHttpBackend) -> None:
    response = httpx.Response(200, json=COUNTS)
    assert _run(http_backend, response, "--max-response-bytes", "5") == Status.UNKNOWN.value


def test_negative_consumer_limit_is_a_usage_error(http_backend: FakeHttpBackend) -> None:
    with pytest.raises(SystemExit) as error:
        CheckRabbitMQQueue().run([*ARGS, "--min-consumers", "-1"])
    assert error.value.code == Status.UNKNOWN.value
    assert not http_backend.requests
