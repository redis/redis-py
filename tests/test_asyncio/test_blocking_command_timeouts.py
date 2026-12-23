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
    CASE_PARAMS,
    FREEZE_AT,
    FREEZE_TIME,
    HUGE_BLOCK_TIME,
    NEXT,
    SOCKET_TIMEOUT,
    SRC,
    TRACKED,
    UNBLOCK_DELAY,
    UNBLOCK_PARAMS,
    BytesName,
    _flatten,
)


async def _assert_next_command_gets_its_own_reply(r):
    await r.set(NEXT, "own reply")
    assert await r.get(NEXT) == "own reply"


async def _after(delay, func, *args):
    await asyncio.sleep(delay)
    return await func(*args)


@pytest.mark.fixed_client
@pytest.mark.parametrize("protocol", [2, 3])
class TestBlockTimeLongerThanSocketTimeout:
    async def _client(self, create_redis, protocol, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        # The fixture runs each test with a single connection and with a pool. A
        # pool hands the one idle connection out again, so the client ID that WAIT
        # is unblocked by is still the one that blocks.
        return await create_redis(protocol=protocol, decode_responses=True, **kwargs)

    async def _helper(self, create_redis, protocol):
        return await self._client(
            create_redis, protocol, flushdb=False, socket_timeout=10
        )

    async def _unblock_later(self, create_redis, protocol, case, r):
        helper = await self._helper(create_redis, protocol)
        blocked_id = await r.client_id()
        return asyncio.create_task(
            _after(UNBLOCK_DELAY, case.unblock, helper, blocked_id)
        )

    @pytest.mark.parametrize("case", CASE_PARAMS)
    async def test_block_without_data_returns_empty_reply(
        self, create_redis, protocol, case
    ):
        r = await self._client(create_redis, protocol)
        start = time.monotonic()
        assert case.empty(await case.call(r, BLOCK_TIME))
        assert time.monotonic() - start >= BLOCK_TIME - 0.05
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.parametrize("case", UNBLOCK_PARAMS)
    @pytest.mark.parametrize("block_time", [BLOCK_TIME, 0], ids=["block", "block_0"])
    async def test_unblocked_after_socket_timeout(
        self, create_redis, protocol, case, block_time
    ):
        r = await self._client(create_redis, protocol)
        unblock = await self._unblock_later(create_redis, protocol, case, r)
        try:
            reply = await case.call(r, block_time)
        finally:
            await unblock
        assert case.unblocked(reply)
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    @pytest.mark.parametrize("case", CASE_PARAMS)
    async def test_next_command_gets_its_own_reply_after_expired_deadline(
        self, create_redis, protocol, case
    ):
        r = await self._client(create_redis, protocol, retry=Retry(NoBackoff(), 0))
        helper = await self._helper(create_redis, protocol)
        freeze = asyncio.create_task(
            _after(FREEZE_AT, helper.execute_command, "DEBUG", "SLEEP", FREEZE_TIME)
        )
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

    async def test_block_time_beyond_the_socket_timeout_range(
        self, create_redis, protocol
    ):
        r = await self._client(create_redis, protocol)
        await r.rpush(SRC, "v")
        assert _flatten(await r.blpop(SRC, timeout=HUGE_BLOCK_TIME)) == [SRC, "v"]
        await _assert_next_command_gets_its_own_reply(r)

    @pytest.mark.onlynoncluster
    async def test_bytes_command_name_is_not_compared_with_str(
        self, create_redis, protocol
    ):
        r = await self._client(create_redis, protocol)
        assert await r.execute_command(BytesName(b"WAIT"), 0, 0) >= 0
        await _assert_next_command_gets_its_own_reply(r)


@pytest.mark.fixed_client
@pytest.mark.onlynoncluster
class TestRelaxedTimeoutDuringBlock:
    """The async mirror of the sync ``TestRelaxedTimeoutDuringBlock``."""

    async def _client(self, create_redis, **kwargs):
        kwargs.setdefault("socket_timeout", SOCKET_TIMEOUT)
        return await create_redis(
            protocol=3,
            decode_responses=True,
            single_connection_client=True,
            **kwargs,
        )

    async def _relax_on_push(self, r, relaxed_timeout):
        await r.client_tracking_on()
        await r.get(TRACKED)
        conn = r.connection

        async def relax(_push):
            conn.set_tmp_settings(tmp_relaxed_timeout=relaxed_timeout)
            conn.update_current_socket_timeout(relaxed_timeout)

        conn._parser.set_invalidation_push_handler(relax)

    async def test_relaxation_moves_the_deadline_past_the_block(self, create_redis):
        r = await self._client(create_redis, retry=Retry(NoBackoff(), 0))
        await self._relax_on_push(r, relaxed_timeout=2)
        helper = await self._client(create_redis, flushdb=False, socket_timeout=10)
        # The push relaxes the timeout, then the server freezes past the original
        # deadline, BLOCK_TIME + SOCKET_TIMEOUT, but not past BLOCK_TIME + 2.
        tasks = [
            asyncio.create_task(_after(0.05, helper.set, TRACKED, "changed")),
            asyncio.create_task(
                _after(FREEZE_AT, helper.execute_command, "DEBUG", "SLEEP", FREEZE_TIME)
            ),
        ]
        try:
            assert await r.blpop(SRC, timeout=BLOCK_TIME) is None
        finally:
            await asyncio.gather(*tasks)
        await _assert_next_command_gets_its_own_reply(r)

    async def test_relaxation_does_not_cut_the_block_short(self, create_redis):
        r = await self._client(create_redis, retry=Retry(NoBackoff(), 0))
        await self._relax_on_push(r, relaxed_timeout=0.2)
        helper = await self._client(create_redis, flushdb=False, socket_timeout=10)
        # The relaxed timeout runs out long before the data is pushed, but only
        # starts once the block ends.
        tasks = [
            asyncio.create_task(_after(0.05, helper.set, TRACKED, "changed")),
            asyncio.create_task(_after(UNBLOCK_DELAY, helper.rpush, SRC, "v")),
        ]
        try:
            assert _flatten(await r.blpop(SRC, timeout=BLOCK_TIME)) == [SRC, "v"]
        finally:
            await asyncio.gather(*tasks)
        await _assert_next_command_gets_its_own_reply(r)
