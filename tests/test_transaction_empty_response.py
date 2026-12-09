import inspect
from unittest.mock import AsyncMock, Mock

import pytest

from redis import Redis
from redis.asyncio import Connection as AsyncConnection
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.cluster import ClusterNode as AsyncClusterNode
from redis.asyncio.cluster import ClusterPipeline as AsyncClusterPipeline
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.cluster import ClusterPipeline
from redis.commands.core import BasicKeyCommands
from redis.connection import Connection
from redis.exceptions import AskError, ExecAbortError, MovedError, ResponseError
from redis.retry import Retry


all_transactions = pytest.mark.parametrize(
    "transaction", ["sync", "async", "sync-cluster", "async-cluster"], indirect=True
)
cluster_transactions = pytest.mark.parametrize(
    "transaction", ["sync-cluster", "async-cluster"], indirect=True
)


@pytest.fixture
def transaction(request):
    is_async = request.param.startswith("async")
    mock_io = AsyncMock if is_async else Mock
    connection = AsyncConnection() if is_async else Connection()
    connection.read_response = mock_io()
    connection.send_packed_command = mock_io()
    client = AsyncRedis() if is_async else Redis()
    client.connection_pool.get_connection = mock_io(return_value=connection)
    client.connection_pool.release = mock_io()

    if not request.param.endswith("cluster"):
        return client.pipeline(), connection

    nodes = Mock(
        _refresh_requested=False, _reinitialize_counter=0, _last_refresh_at=None
    )
    nodes._error_instead_of_retry.return_value = None
    nodes.move_slot = mock_io()

    # Slot discovery is outside these tests. Empty MGET has no slot of its own.
    def determine_slot(command, *args):
        return 1 if args else None

    if is_async:
        cluster = Mock(
            _initialize=False,
            retry=AsyncRetry(NoBackoff(), 0),
            nodes_manager=nodes,
            reinitialize_steps=0,
            reinitialize_counter=0,
            response_callbacks=client.response_callbacks,
        )
        cluster._initialize_due.return_value = False
        cluster.commands_parser.node = None
        cluster._determine_slot = AsyncMock(side_effect=determine_slot)
        node = Mock(
            host="127.0.0.1",
            acquire_connection=Mock(return_value=connection),
            parse_response=AsyncClusterNode("127.0.0.1", 6379).parse_response,
            _prepare_acquired_connection=AsyncMock(),
            _himport_prepare_pipeline=AsyncMock(),
            disconnect_if_needed=AsyncMock(),
        )
        pipe = AsyncClusterPipeline(cluster, transaction=True)
    else:
        node = Mock(host="127.0.0.1", redis_connection=client)
        pipe = ClusterPipeline(
            nodes,
            Mock(),
            cluster_response_callbacks={},
            reinitialize_steps=0,
            retry=Retry(NoBackoff(), 0),
            transaction=True,
        )
        pipe.determine_slot = determine_slot

    nodes.get_node_from_slot.return_value = node
    return pipe, connection


async def execute(pipe, raise_on_error=True):
    result = pipe.execute(raise_on_error=raise_on_error)
    if inspect.isawaitable(result):
        return await result
    return result


def queue_empty_mget(pipe):
    # Cluster pipelines block mget(). Use the shared command to stage its
    # EMPTY_RESPONSE and exercise the transaction executor.
    return BasicKeyCommands.mget(pipe, [])


@all_transactions
@pytest.mark.parametrize("raise_on_error", [True, False])
async def test_empty_response_preserves_queue_error_and_pipeline_reuse(
    transaction, raise_on_error
):
    pipe, connection = transaction
    queue_error = ResponseError("wrong number of arguments")
    connection.read_response.side_effect = [b"OK", queue_error, ExecAbortError("abort")]
    queue_empty_mget(pipe).zrem("key")

    with pytest.raises(ResponseError, match=r"Command # 2 \(ZREM key\)") as exc:
        await execute(pipe, raise_on_error)
    assert exc.value is queue_error

    # A subsequent transaction still maps EXEC entries to their original commands.
    exec_value = b"first" if raise_on_error else ResponseError("wrong type")
    queue_empty_mget(pipe).get("key")
    queue_empty_mget(pipe).get("key")
    queue_empty_mget(pipe)
    connection.read_response.side_effect = [
        b"OK",
        b"QUEUED",
        b"QUEUED",
        [exec_value, b"last"],
    ]
    assert await execute(pipe, raise_on_error) == [[], exec_value, [], b"last", []]


@all_transactions
async def test_empty_response_alone_preserves_exec_abort(transaction):
    pipe, connection = transaction
    abort = ExecAbortError("transaction aborted")
    # A cluster transaction needs a target even when it sends no keyed commands.
    if hasattr(pipe, "_execution_strategy"):
        pipe._execution_strategy._pipeline_slots.add(1)
    queue_empty_mget(pipe)
    connection.read_response.side_effect = [b"OK", abort]

    with pytest.raises(ExecAbortError) as exc:
        await execute(pipe)
    assert exc.value is abort


@all_transactions
@pytest.mark.parametrize(
    "error_type, message",
    [
        (ResponseError, "MULTI failed"),
        (MovedError, "1 127.0.0.1:6380"),
        (AskError, "1 127.0.0.1:6380"),
    ],
)
async def test_multi_error_is_raised_after_reading_exec(
    transaction, error_type, message
):
    pipe, connection = transaction
    for exec_reply in (ExecAbortError("abort"), [b"value"]):
        multi_error = error_type(message)
        later_reply = (
            ResponseError("GET failed")
            if isinstance(exec_reply, Exception)
            else b"QUEUED"
        )
        queue_empty_mget(pipe).get("key")
        connection.read_response.reset_mock(side_effect=True)
        connection.read_response.side_effect = [multi_error, later_reply, exec_reply]

        with pytest.raises(error_type) as exc:
            await execute(pipe, raise_on_error=False)
        assert exc.value is multi_error
        assert connection.read_response.call_count == 3


@cluster_transactions
@pytest.mark.parametrize("error_type", [MovedError, AskError])
async def test_cluster_empty_response_preserves_redirect_and_retry(
    transaction, error_type
):
    pipe, connection = transaction
    redirect = error_type("1 127.0.0.1:6380")
    queue_empty_mget(pipe).get("key")
    connection.read_response.side_effect = [b"OK", redirect, ExecAbortError("abort")]

    with pytest.raises(error_type, match=r"Command # 2 \(GET key\)") as exc:
        await execute(pipe)
    assert exc.value is redirect

    pipe._execution_strategy._retry.update_retries(1)
    queue_empty_mget(pipe).get("key")
    connection.read_response.side_effect = [
        b"OK",
        error_type("1 127.0.0.1:6380"),
        ExecAbortError("abort"),
        b"OK",
        b"QUEUED",
        [b"value"],
    ]
    assert await execute(pipe) == [[], b"value"]


@cluster_transactions
@pytest.mark.parametrize("raise_on_error", [True, False])
async def test_cluster_inserts_queue_error_at_original_position(
    transaction, raise_on_error
):
    pipe, connection = transaction
    queue_error = ResponseError("queue error")
    queue_empty_mget(pipe).get("key")
    queue_empty_mget(pipe).get("key")
    queue_empty_mget(pipe).get("key")
    connection.read_response.side_effect = [
        b"OK",
        b"QUEUED",
        queue_error,
        b"QUEUED",
        [b"first", b"last"],
    ]

    if raise_on_error:
        with pytest.raises(ResponseError, match=r"Command # 4 \(GET key\)") as exc:
            await execute(pipe)
        assert exc.value is queue_error
    else:
        assert await execute(pipe, raise_on_error=False) == [
            [],
            b"first",
            [],
            queue_error,
            [],
            b"last",
        ]
