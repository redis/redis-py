"""Blocking commands whose block time is longer than ``socket_timeout`` (#2807).

The client reads the reply to a blocking command with its block time plus
``socket_timeout``, waits without a deadline for a block time of 0, and drops the
connection when that deadline expires so a late reply never reaches the next command.

One command per family runs against the server here. ``TestBlockTime`` in
``tests/test_command_metadata.py`` covers where every blocking command carries its
block time.
"""

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

import pytest

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from .conftest import _get_client

# The server ends a block up to 1/hz late, 100 ms by default, so SOCKET_TIMEOUT has to
# leave room for that on top of a slow CI machine.
SOCKET_TIMEOUT = 0.25
BLOCK_TIME = 0.6
# Unblocks the command after SOCKET_TIMEOUT has passed, and before BLOCK_TIME ends.
UNBLOCK_DELAY = 0.4
# The server is frozen from FREEZE_AT for FREEZE_TIME, so the reply arrives just after
# the deadline, BLOCK_TIME + SOCKET_TIMEOUT.
FREEZE_AT = 0.1
FREEZE_TIME = 1
# More replicas than any test topology has, so WAIT always blocks.
WAIT_REPLICAS = 1024

# One hash slot, so the two-key commands also run on a cluster.
SRC = "{blocking}src"
NEXT = "{blocking}next"
TRACKED = "{blocking}tracked"

# Valid for the server, and more seconds than a socket timeout can hold.
HUGE_BLOCK_TIME = 10**10


class BytesName(bytes):
    """A command name that fails when compared with a str, as under ``python -bb``."""

    __hash__ = bytes.__hash__

    def __eq__(self, other):
        assert not isinstance(other, str), "bytes command name compared with a str"
        return super().__eq__(other)


def _flatten(reply: Any) -> list:
    if isinstance(reply, dict):
        return _flatten(list(reply.items()))
    if isinstance(reply, (list, tuple)):
        return [item for part in reply for item in _flatten(part)]
    return [reply]


def _assert_next_command_gets_its_own_reply(r):
    r.set(NEXT, "own reply")
    assert r.get(NEXT) == "own reply"


def _push_list(r, blocked_id):
    return r.rpush(SRC, "v")


def _push_zset(r, blocked_id):
    return r.zadd(SRC, {"v": 1})


def _push_stream(r, blocked_id):
    return r.xadd(SRC, {"f": "v"})


def _unblock_client(r, blocked_id):
    return r.client_unblock(blocked_id)


def _has_pushed_value(reply):
    return "v" in _flatten(reply)


@dataclass(frozen=True)
class BlockingCase:
    """One blocking command per family, called the way its command method sends it.

    ``call`` takes the client and a block time in seconds and returns the reply, or
    a coroutine for an async client. ``unblock`` takes a second client and the ID of
    the blocked one, and ends the block early. ``empty`` is true of the reply when the
    block ends on its own, and ``unblocked`` when ``unblock`` ended it.
    """

    name: str
    call: Callable[[Any, float], Any]
    unblock: Callable[[Any, int], Any]
    empty: Callable[[Any], bool] = lambda reply: not reply
    unblocked: Callable[[Any], bool] = _has_pushed_value


CASES = [
    BlockingCase("list", lambda r, t: r.blpop(SRC, timeout=t), _push_list),
    BlockingCase("sorted_set", lambda r, t: r.bzpopmin(SRC, timeout=t), _push_zset),
    BlockingCase(
        "multi_pop", lambda r, t: r.blmpop(t, 1, SRC, direction="LEFT"), _push_list
    ),
    BlockingCase(
        "stream", lambda r, t: r.xread({SRC: "$"}, block=int(t * 1000)), _push_stream
    ),
    BlockingCase(
        "wait",
        lambda r, t: r.execute_command("WAIT", WAIT_REPLICAS, int(t * 1000)),
        _unblock_client,
        empty=lambda reply: reply < WAIT_REPLICAS,
        unblocked=lambda reply: reply < WAIT_REPLICAS,
    ),
]

CASE_PARAMS = [pytest.param(case, id=case.name) for case in CASES]
# On a cluster, CLIENT UNBLOCK may reach another node than the one WAIT blocks on.
UNBLOCK_PARAMS = [
    pytest.param(
        case,
        id=case.name,
        marks=pytest.mark.onlynoncluster if case.unblock is _unblock_client else (),
    )
    for case in CASES
]


@pytest.mark.fixed_client
@pytest.mark.parametrize("protocol", [2, 3])
class TestBlockTimeLongerThanSocketTimeout:
    def _client(self, request, protocol, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        # One connection, so the client ID that WAIT is unblocked by is the one
        # that blocks, and the next command reads from the socket a late reply
        # would arrive on if the connection were kept.
        kwargs.setdefault("single_connection_client", True)
        return _get_client(
            redis.Redis, request, protocol=protocol, decode_responses=True, **kwargs
        )

    def _helper(self, request, protocol):
        return self._client(request, protocol, flushdb=False, socket_timeout=10)

    def _unblock_later(self, request, protocol, case, r):
        return threading.Timer(
            UNBLOCK_DELAY,
            case.unblock,
            (self._helper(request, protocol), r.client_id()),
        )

    @pytest.mark.parametrize("case", CASE_PARAMS)
    def test_block_without_data_returns_empty_reply(self, request, protocol, case):
        r = self._client(request, protocol)
        start = time.monotonic()
        assert case.empty(case.call(r, BLOCK_TIME))
        assert time.monotonic() - start >= BLOCK_TIME - 0.05
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.parametrize("case", UNBLOCK_PARAMS)
    @pytest.mark.parametrize("block_time", [BLOCK_TIME, 0], ids=["block", "block_0"])
    def test_unblocked_after_socket_timeout(self, request, protocol, case, block_time):
        r = self._client(request, protocol)
        timer = self._unblock_later(request, protocol, case, r)
        timer.start()
        try:
            reply = case.call(r, block_time)
        finally:
            timer.join()
        assert case.unblocked(reply)
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    @pytest.mark.parametrize("case", CASE_PARAMS)
    def test_next_command_gets_its_own_reply_after_expired_deadline(
        self, request, protocol, case
    ):
        r = self._client(request, protocol, retry=Retry(NoBackoff(), 0))
        timer = threading.Timer(
            FREEZE_AT,
            self._helper(request, protocol).execute_command,
            ("DEBUG", "SLEEP", FREEZE_TIME),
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

    def test_block_time_beyond_the_socket_timeout_range(self, request, protocol):
        r = self._client(request, protocol)
        r.rpush(SRC, "v")
        assert _flatten(r.blpop(SRC, timeout=HUGE_BLOCK_TIME)) == [SRC, "v"]
        _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    def test_bytes_command_name_is_not_compared_with_str(self, request, protocol):
        r = self._client(request, protocol)
        assert r.execute_command(BytesName(b"WAIT"), 0, 0) >= 0
        _assert_next_command_gets_its_own_reply(r)


@pytest.mark.fixed_client
@pytest.mark.onlynoncluster
class TestRelaxedTimeoutDuringBlock:
    """A maintenance notification that relaxes the timeout while a command blocks.

    The server can't be made to send a maintenance notification, so an invalidation
    push from client-side tracking stands in for it: it reaches the connection in the
    middle of the blocking read, and its handler relaxes the timeout the way
    ``MaintNotificationsConnectionHandler`` does.
    """

    def _client(self, request, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        return _get_client(
            redis.Redis,
            request,
            protocol=3,
            decode_responses=True,
            single_connection_client=True,
            **kwargs,
        )

    def _relax_on_push(self, r, relaxed_timeout):
        conn = r.connection

        def relax(_push):
            conn.set_tmp_settings(tmp_relaxed_timeout=relaxed_timeout)
            conn.update_current_socket_timeout(relaxed_timeout)

        r.client_tracking_on()
        r.get(TRACKED)
        conn._parser.set_invalidation_push_handler(relax)

    def _after(self, delay, func, *args):
        timer = threading.Timer(delay, func, args)
        timer.start()
        return timer

    def test_relaxation_moves_the_deadline_past_the_block(self, request):
        r = self._client(request, retry=Retry(NoBackoff(), 0))
        self._relax_on_push(r, relaxed_timeout=2)
        helper = self._client(request, flushdb=False, socket_timeout=10)
        # The push relaxes the timeout, then the server freezes past the original
        # deadline, BLOCK_TIME + SOCKET_TIMEOUT, but not past BLOCK_TIME + 2.
        timers = [
            self._after(0.05, helper.set, TRACKED, "changed"),
            self._after(
                FREEZE_AT, helper.execute_command, "DEBUG", "SLEEP", FREEZE_TIME
            ),
        ]
        try:
            assert r.blpop(SRC, timeout=BLOCK_TIME) is None
        finally:
            for timer in timers:
                timer.join()
        _assert_next_command_gets_its_own_reply(r)

    def test_relaxation_does_not_cut_the_block_short(self, request):
        r = self._client(request, retry=Retry(NoBackoff(), 0))
        self._relax_on_push(r, relaxed_timeout=0.2)
        helper = self._client(request, flushdb=False, socket_timeout=10)
        # The relaxed timeout runs out long before the data is pushed, but only
        # starts once the block ends.
        timers = [
            self._after(0.05, helper.set, TRACKED, "changed"),
            self._after(UNBLOCK_DELAY, helper.rpush, SRC, "v"),
        ]
        try:
            assert _flatten(r.blpop(SRC, timeout=BLOCK_TIME)) == [SRC, "v"]
        finally:
            for timer in timers:
                timer.join()
        _assert_next_command_gets_its_own_reply(r)
