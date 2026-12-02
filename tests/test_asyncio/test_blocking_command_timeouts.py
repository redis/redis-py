"""Blocking commands whose block time is longer than ``socket_timeout`` (#2807).

The async mirror of ``tests/test_blocking_command_timeouts.py``, over the same cases.
"""

import asyncio
import time

import pytest

from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import TimeoutError
from tests.test_blocking_command_timeouts import (
    BLOCK_TIME,
    NEXT,
    PUSH_DELAY,
    SOCKET_TIMEOUT,
    SRC,
    _flatten,
    cases,
)


async def _assert_next_command_gets_its_own_reply(r):
    await r.set(NEXT, "own reply")
    assert await r.get(NEXT) == "own reply"


@pytest.mark.fixed_client
@pytest.mark.parametrize("protocol", [2, 3])
class TestBlockTimeLongerThanSocketTimeout:
    async def _client(self, create_redis, protocol, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        return await create_redis(protocol=protocol, decode_responses=True, **kwargs)

    async def _push_later(self, create_redis, protocol, case):
        pusher = await self._client(
            create_redis, protocol, flushdb=False, socket_timeout=10
        )

        async def push():
            await asyncio.sleep(PUSH_DELAY)
            await case.push(pusher)

        return asyncio.create_task(push())

    @pytest.mark.parametrize("case", cases())
    async def test_block_without_data_returns_empty_reply(
        self, create_redis, protocol, case
    ):
        r = await self._client(create_redis, protocol)
        if case.prepare:
            await case.prepare(r)
        start = time.monotonic()
        assert case.empty(await case.call(r, BLOCK_TIME))
        assert time.monotonic() - start >= BLOCK_TIME - 0.05
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.parametrize("case", cases(pushable=True))
    async def test_data_pushed_during_block_is_returned(
        self, create_redis, protocol, case
    ):
        r = await self._client(create_redis, protocol)
        if case.prepare:
            await case.prepare(r)
        push = await self._push_later(create_redis, protocol, case)
        try:
            reply = await case.call(r, BLOCK_TIME)
        finally:
            await push
        assert "v" in _flatten(reply)
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.parametrize("case", cases(pushable=True))
    async def test_block_time_zero_waits_past_socket_timeout(
        self, create_redis, protocol, case
    ):
        r = await self._client(create_redis, protocol)
        if case.prepare:
            await case.prepare(r)
        push = await self._push_later(create_redis, protocol, case)
        try:
            reply = await case.call(r, 0)
        finally:
            await push
        assert "v" in _flatten(reply)
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    @pytest.mark.parametrize("case", cases())
    async def test_next_command_gets_its_own_reply_after_expired_deadline(
        self, create_redis, protocol, case
    ):
        # One connection, so the next command reads from the socket the late reply
        # would arrive on if the connection were kept.
        r = await self._client(
            create_redis,
            protocol,
            single_connection_client=True,
            retry=Retry(NoBackoff(), 0),
        )
        if case.prepare:
            await case.prepare(r)
        sleeper = await self._client(
            create_redis, protocol, flushdb=False, socket_timeout=10
        )

        async def freeze_server():
            # Past the deadline, BLOCK_TIME + SOCKET_TIMEOUT, so the reply arrives
            # after the client has given up on it.
            await asyncio.sleep(0.1)
            await sleeper.execute_command("DEBUG", "SLEEP", BLOCK_TIME + 1)

        freeze = asyncio.create_task(freeze_server())
        try:
            with pytest.raises(TimeoutError):
                await case.call(r, BLOCK_TIME)
        finally:
            await freeze
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    async def test_raw_execute_command_gets_the_deadline(self, create_redis, protocol):
        r = await self._client(create_redis, protocol)
        assert await r.execute_command("blpop", SRC, BLOCK_TIME) is None
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    async def test_no_socket_timeout_still_waits(self, create_redis, protocol):
        r = await self._client(create_redis, protocol, socket_timeout=None)
        assert await r.blpop(SRC, timeout=BLOCK_TIME) is None
