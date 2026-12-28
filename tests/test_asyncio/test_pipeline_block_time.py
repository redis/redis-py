"""Async pipelines must read blocking-command replies with the command block time.

These tests mock the connection, so they do not need a live Redis server.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest

import redis.asyncio as redis
from redis.asyncio.cluster import ClusterNode, PipelineCommand, TransactionStrategy
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff


async def _async_retry(do, fail, is_retryable=None, with_failure_count=False):
    return await do()


def _mock_async_connection(replies):
    conn = MagicMock()
    conn.host = "localhost"
    conn.port = 6379
    conn.db = 0
    conn.himport_registry = None
    conn._resp2_fallback = False
    conn.pack_commands.return_value = b"packed"
    conn.send_packed_command = AsyncMock()
    conn.read_response = AsyncMock(side_effect=list(replies))
    conn.retry.call_with_retry = _async_retry
    return conn


def _read_block_times(conn):
    times = []
    for call in conn.read_response.call_args_list:
        times.append(call.kwargs.get("_block_time"))
    return times


def _async_pipeline(replies):
    conn = _mock_async_connection(replies)
    client = redis.Redis(host="localhost", socket_timeout=0.25)
    client.connection_pool.get_connection = AsyncMock(return_value=conn)
    client.connection_pool.release = AsyncMock()
    return conn, client.pipeline(transaction=False)


def _async_transaction_strategy():
    pipe = MagicMock()
    pipe.cluster_client.retry = Retry(NoBackoff(), 0)
    return TransactionStrategy(pipe)


@pytest.mark.fixed_client
async def test_async_pipeline_reads_blocking_command_with_block_time():
    conn, pipe = _async_pipeline([None, b"v"])
    pipe.blpop("q", 5)
    pipe.get("k")
    await pipe.execute()

    assert _read_block_times(conn) == [5.0, None]


@pytest.mark.fixed_client
async def test_async_pipeline_reads_xread_block_in_seconds():
    conn, pipe = _async_pipeline([None])
    pipe.xread({"s": "0-0"}, block=1500)
    await pipe.execute()

    assert _read_block_times(conn) == [1.5]


@pytest.mark.fixed_client
async def test_async_pipeline_reads_zero_timeout_as_infinite_block():
    conn, pipe = _async_pipeline([None])
    pipe.blpop("q", 0)
    await pipe.execute()

    assert _read_block_times(conn) == [0.0]


@pytest.mark.fixed_client
async def test_async_pipeline_reads_float_timeouts():
    conn, pipe = _async_pipeline([None, None])
    pipe.blpop("q", 0.5)
    pipe.bzpopmin("z", 0.5)
    await pipe.execute()

    assert _read_block_times(conn) == [0.5, 0.5]


@pytest.mark.fixed_client
async def test_async_pipeline_reads_multiple_blocking_commands_with_own_block_times():
    conn, pipe = _async_pipeline([None, None, b"v"])
    pipe.blpop("q", 3)
    pipe.blpop("q", 5)
    pipe.get("k")
    await pipe.execute()

    assert _read_block_times(conn) == [3.0, 5.0, None]


@pytest.mark.fixed_client
async def test_async_cluster_pipeline_reads_blocking_command_with_block_time():
    conn = _mock_async_connection([None, b"v"])
    conn.should_reconnect.return_value = False
    conn.is_connected = False
    node = ClusterNode("127.0.0.1", 6379)
    node._free.append(conn)
    node._connections.append(conn)

    commands = [
        PipelineCommand(0, "BLPOP", "q", 5),
        PipelineCommand(1, "GET", "k"),
    ]
    await node.execute_pipeline(commands)

    assert _read_block_times(conn) == [5.0, None]


@pytest.mark.fixed_client
async def test_async_cluster_transaction_strategy_reads_blocking_command_with_block_time():
    strategy = _async_transaction_strategy()
    connection = MagicMock()
    connection.send_command = AsyncMock()
    redis_node = MagicMock()
    redis_node.parse_response = AsyncMock(return_value=None)

    await strategy._send_command_parse_response(
        connection, redis_node, "BLPOP", "BLPOP", "q", 5
    )
    assert redis_node.parse_response.call_args.kwargs.get("_block_time") == 5.0

    await strategy._send_command_parse_response(
        connection, redis_node, "GET", "GET", "k"
    )
    assert redis_node.parse_response.call_args.kwargs.get("_block_time") is None
