"""Pipelines must read blocking-command replies with the command block time.

Issue #2807 made a standalone blocking command wait for its block time plus
``socket_timeout``. Queued pipeline commands, cluster pipelines, and cluster
watched-pipeline immediate commands still read with ``socket_timeout`` alone.
These tests mock the connection, so they do not need a live Redis server.
"""

from unittest.mock import MagicMock

import pytest

import redis
from redis.backoff import NoBackoff
from redis.cluster import NodeCommands, PipelineCommand, TransactionStrategy
from redis.retry import Retry


def _sync_retry(do, fail, is_retryable=None, with_failure_count=False):
    return do()


def _mock_sync_connection(replies):
    conn = MagicMock()
    conn.host = "localhost"
    conn.port = 6379
    conn.db = 0
    conn.himport_registry = None
    conn._resp2_fallback = False
    conn.pack_commands.return_value = b"packed"
    conn.read_response.side_effect = list(replies)
    conn.retry.call_with_retry = _sync_retry
    return conn


def _read_block_times(conn):
    times = []
    for call in conn.read_response.call_args_list:
        times.append(call.kwargs.get("_block_time"))
    return times


def _sync_pipeline(replies):
    conn = _mock_sync_connection(replies)
    client = redis.Redis(host="localhost", socket_timeout=0.25)
    client.connection_pool.get_connection = MagicMock(return_value=conn)
    client.connection_pool.release = MagicMock()
    return conn, client.pipeline(transaction=False)


def _sync_transaction_strategy():
    pipe = MagicMock()
    pipe.retry = Retry(NoBackoff(), 0)
    pipe.nodes_manager = MagicMock()
    return TransactionStrategy(pipe)


@pytest.mark.fixed_client
def test_pipeline_reads_blocking_command_with_block_time():
    conn, pipe = _sync_pipeline([None, b"v"])
    pipe.blpop("q", 5)
    pipe.get("k")
    pipe.execute()

    assert _read_block_times(conn) == [5.0, None]


@pytest.mark.fixed_client
def test_pipeline_reads_xread_block_in_seconds():
    conn, pipe = _sync_pipeline([None])
    pipe.xread({"s": "0-0"}, block=1500)
    pipe.execute()

    assert _read_block_times(conn) == [1.5]


@pytest.mark.fixed_client
def test_pipeline_reads_zero_timeout_as_infinite_block():
    conn, pipe = _sync_pipeline([None])
    pipe.blpop("q", 0)
    pipe.execute()

    assert _read_block_times(conn) == [0.0]


@pytest.mark.fixed_client
def test_pipeline_reads_float_timeouts():
    conn, pipe = _sync_pipeline([None, None])
    pipe.blpop("q", 0.5)
    pipe.bzpopmin("z", 0.5)
    pipe.execute()

    assert _read_block_times(conn) == [0.5, 0.5]


@pytest.mark.fixed_client
def test_pipeline_reads_multiple_blocking_commands_with_own_block_times():
    conn, pipe = _sync_pipeline([None, None, b"v"])
    pipe.blpop("q", 3)
    pipe.blpop("q", 5)
    pipe.get("k")
    pipe.execute()

    assert _read_block_times(conn) == [3.0, 5.0, None]


@pytest.mark.fixed_client
def test_cluster_pipeline_reads_blocking_command_with_block_time():
    parse_response = MagicMock(return_value=None)
    pool = MagicMock()
    conn = MagicMock()
    conn.pack_commands.return_value = b"packed"
    node = NodeCommands(parse_response, pool, conn)
    node.append(PipelineCommand(("BLPOP", "q", 5), {}, 0))
    node.append(PipelineCommand(("GET", "k"), {}, 1))

    node.write()
    node.read()

    assert parse_response.call_args_list[0].kwargs.get("_block_time") == 5.0
    assert parse_response.call_args_list[1].kwargs.get("_block_time") is None


@pytest.mark.fixed_client
def test_cluster_transaction_strategy_reads_blocking_command_with_block_time():
    strategy = _sync_transaction_strategy()
    conn = MagicMock()
    redis_node = MagicMock()
    redis_node.parse_response.return_value = None

    strategy._send_command_parse_response(conn, redis_node, "BLPOP", "BLPOP", "q", 5)
    assert redis_node.parse_response.call_args.kwargs.get("_block_time") == 5.0

    strategy._send_command_parse_response(conn, redis_node, "GET", "GET", "k")
    assert redis_node.parse_response.call_args.kwargs.get("_block_time") is None
