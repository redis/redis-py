"""Blocking commands whose block time is longer than ``socket_timeout`` (#2807).

The client reads the reply to a blocking command with its block time plus
``socket_timeout``, waits without a deadline for a block time of 0, and drops the
connection when that deadline expires so a late reply never reaches the next command.
"""

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable

import pytest

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from .conftest import _get_client, skip_if_server_version_lt

SOCKET_TIMEOUT = 0.25
BLOCK_TIME = 1
# Pushed after SOCKET_TIMEOUT has passed, and before BLOCK_TIME ends.
PUSH_DELAY = 2 * SOCKET_TIMEOUT

# One hash slot, so the two-key commands also run on a cluster.
SRC = "{blocking}src"
DST = "{blocking}dst"
NEXT = "{blocking}next"


def _flatten(reply: Any) -> list:
    if isinstance(reply, dict):
        return _flatten(list(reply.items()))
    if isinstance(reply, (list, tuple)):
        return [item for part in reply for item in _flatten(part)]
    return [reply]


def _assert_next_command_gets_its_own_reply(r):
    r.set(NEXT, "own reply")
    assert r.get(NEXT) == "own reply"


def _push_list(r):
    return r.rpush(SRC, "v")


def _push_zset(r):
    return r.zadd(SRC, {"v": 1})


def _push_stream(r):
    return r.xadd(SRC, {"f": "v"})


def _create_group(r):
    return r.xgroup_create(SRC, "g", id="$", mkstream=True)


@dataclass(frozen=True)
class BlockingCase:
    """One blocking command, called the way the command method sends it.

    ``call`` takes the client and a block time in seconds and returns the reply, or
    a coroutine for an async client. ``push`` adds what unblocks the command, and is
    None for WAIT and WAITAOF, which a server without replicas never unblocks early.
    ``empty`` is the reply when the block ends without data.
    """

    name: str
    call: Callable[[Any, float], Any]
    push: Callable[[Any], Any] | None
    prepare: Callable[[Any], Any] | None = None
    empty: Callable[[Any], bool] = field(default=lambda reply: not reply)
    marks: tuple = ()


CASES = [
    BlockingCase("blpop", lambda r, t: r.blpop(SRC, timeout=t), _push_list),
    BlockingCase("brpop", lambda r, t: r.brpop(SRC, timeout=t), _push_list),
    BlockingCase(
        "brpoplpush", lambda r, t: r.brpoplpush(SRC, DST, timeout=t), _push_list
    ),
    BlockingCase("blmove", lambda r, t: r.blmove(SRC, DST, timeout=t), _push_list),
    BlockingCase(
        "blmovem",
        lambda r, t: r.blmovem(SRC, DST, timeout=t),
        _push_list,
        marks=(skip_if_server_version_lt("8.9.0"),),
    ),
    BlockingCase(
        "blmpop", lambda r, t: r.blmpop(t, 1, SRC, direction="LEFT"), _push_list
    ),
    BlockingCase("bzpopmin", lambda r, t: r.bzpopmin(SRC, timeout=t), _push_zset),
    BlockingCase("bzpopmax", lambda r, t: r.bzpopmax(SRC, timeout=t), _push_zset),
    BlockingCase("bzmpop", lambda r, t: r.bzmpop(t, 1, [SRC], min=True), _push_zset),
    BlockingCase(
        "xread",
        lambda r, t: r.xread({SRC: "$"}, block=int(t * 1000)),
        _push_stream,
    ),
    BlockingCase(
        "xreadgroup",
        lambda r, t: r.xreadgroup("g", "c", {SRC: ">"}, block=int(t * 1000)),
        _push_stream,
        prepare=_create_group,
    ),
    BlockingCase(
        "wait",
        lambda r, t: r.execute_command("WAIT", 1, int(t * 1000)),
        None,
        empty=lambda reply: reply == 0,
    ),
    BlockingCase(
        "waitaof",
        lambda r, t: r.execute_command("WAITAOF", 0, 1, int(t * 1000)),
        None,
        empty=lambda reply: list(reply) == [0, 0],
        marks=(skip_if_server_version_lt("7.2.0"),),
    ),
]


def cases(*, pushable: bool = False):
    return [
        pytest.param(case, id=case.name, marks=case.marks)
        for case in CASES
        if case.push is not None or not pushable
    ]


@pytest.mark.fixed_client
@pytest.mark.parametrize("protocol", [2, 3])
class TestBlockTimeLongerThanSocketTimeout:
    def _client(self, request, protocol, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        kwargs.setdefault("single_connection_client", False)
        return _get_client(
            redis.Redis, request, protocol=protocol, decode_responses=True, **kwargs
        )

    def _push_later(self, request, protocol, case):
        pusher = self._client(request, protocol, flushdb=False, socket_timeout=10)
        return threading.Timer(PUSH_DELAY, case.push, (pusher,))

    @pytest.mark.parametrize("case", cases())
    def test_block_without_data_returns_empty_reply(self, request, protocol, case):
        r = self._client(request, protocol)
        if case.prepare:
            case.prepare(r)
        start = time.monotonic()
        assert case.empty(case.call(r, BLOCK_TIME))
        assert time.monotonic() - start >= BLOCK_TIME - 0.05
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.parametrize("case", cases(pushable=True))
    def test_data_pushed_during_block_is_returned(self, request, protocol, case):
        r = self._client(request, protocol)
        if case.prepare:
            case.prepare(r)
        timer = self._push_later(request, protocol, case)
        timer.start()
        try:
            reply = case.call(r, BLOCK_TIME)
        finally:
            timer.join()
        assert "v" in _flatten(reply)
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.parametrize("case", cases(pushable=True))
    def test_block_time_zero_waits_past_socket_timeout(self, request, protocol, case):
        r = self._client(request, protocol)
        if case.prepare:
            case.prepare(r)
        timer = self._push_later(request, protocol, case)
        timer.start()
        try:
            reply = case.call(r, 0)
        finally:
            timer.join()
        assert "v" in _flatten(reply)
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    @pytest.mark.parametrize("case", cases())
    def test_next_command_gets_its_own_reply_after_expired_deadline(
        self, request, protocol, case
    ):
        # One connection, so the next command reads from the socket the late reply
        # would arrive on if the connection were kept.
        r = self._client(
            request,
            protocol,
            single_connection_client=True,
            retry=Retry(NoBackoff(), 0),
        )
        if case.prepare:
            case.prepare(r)
        sleeper = self._client(request, protocol, flushdb=False, socket_timeout=10)
        # Freeze the server past the deadline, BLOCK_TIME + SOCKET_TIMEOUT, so the
        # reply arrives after the client has given up on it.
        timer = threading.Timer(
            0.1, sleeper.execute_command, ("DEBUG", "SLEEP", BLOCK_TIME + 1)
        )
        timer.start()
        try:
            with pytest.raises(redis.TimeoutError):
                case.call(r, BLOCK_TIME)
        finally:
            timer.join()
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    def test_raw_execute_command_gets_the_deadline(self, request, protocol):
        r = self._client(request, protocol)
        assert r.execute_command("blpop", SRC, BLOCK_TIME) is None
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    def test_no_socket_timeout_still_waits(self, request, protocol):
        r = self._client(request, protocol, socket_timeout=None)
        assert r.blpop(SRC, timeout=BLOCK_TIME) is None
