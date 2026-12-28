"""Async pipelines must read blocking-command replies with the command block time.

These tests mock the connection, so they do not need a live Redis server.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest

import redis.asyncio as redis
from redis.asyncio.cluster import ClusterNode, PipelineCommand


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


@pytest.mark.fixed_client
async def test_async_pipeline_reads_blocking_command_with_block_time():
    conn = _mock_async_connection([None, b"v"])
    client = redis.Redis(host="localhost", socket_timeout=0.25)
    client.connection_pool.get_connection = AsyncMock(return_value=conn)
    client.connection_pool.release = AsyncMock()

    pipe = client.pipeline(transaction=False)
    pipe.blpop("q", 5)
    pipe.get("k")
    await pipe.execute()

    assert _read_block_times(conn) == [5.0, None]


@pytest.mark.fixed_client
async def test_async_pipeline_reads_xread_block_in_seconds():
    conn = _mock_async_connection([None])
    client = redis.Redis(host="localhost", socket_timeout=0.25)
    client.connection_pool.get_connection = AsyncMock(return_value=conn)
    client.connection_pool.release = AsyncMock()

    pipe = client.pipeline(transaction=False)
    pipe.xread({"s": "0-0"}, block=1500)
    await pipe.execute()

    assert _read_block_times(conn) == [1.5]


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
