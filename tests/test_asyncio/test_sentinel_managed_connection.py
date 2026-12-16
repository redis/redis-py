import asyncio
import socket
from unittest import mock

import pytest
import redis.asyncio
from redis.asyncio.retry import Retry
from redis.asyncio.sentinel import SentinelManagedConnection, SlaveNotFoundError
from redis.backoff import NoBackoff
from redis.exceptions import AuthenticationError, ConnectionError, ResponseError
from redis.observability.metrics import CloseReason

from tests.conftest import skip_if_redis_enterprise

# Redis Enterprise has no Sentinel.
pytestmark = [pytest.mark.asyncio, skip_if_redis_enterprise()]


@pytest.mark.fixed_client
async def test_connect_retry_on_timeout_error(connect_args):
    """Test that the _connect function is retried in case of a timeout"""
    connection_pool = mock.AsyncMock()
    connection_pool.get_master_address = mock.AsyncMock(
        return_value=(connect_args["host"], connect_args["port"])
    )
    conn = SentinelManagedConnection(
        retry_on_timeout=True,
        retry=Retry(NoBackoff(), 3),
        connection_pool=connection_pool,
    )
    origin_connect = conn._connect
    conn._connect = mock.AsyncMock()

    async def mock_connect():
        # connect only on the last retry
        if conn._connect.call_count <= 2:
            raise socket.timeout
        else:
            return await origin_connect()

    conn._connect.side_effect = mock_connect
    await conn.connect()
    assert conn._connect.call_count == 3
    assert connection_pool.get_master_address.call_count == 3
    await conn.disconnect()


@pytest.mark.fixed_client
async def test_read_response_disconnects_on_base_exception(connect_args):
    """
    Mirror of the sync test: a BaseException at the socket read leaves the reply
    unread, so the connection must be closed rather than reused. See #1128.
    """
    connection_pool = mock.AsyncMock()
    connection_pool.get_master_address = mock.AsyncMock(
        return_value=(connect_args["host"], connect_args["port"])
    )
    connection_pool.is_master = True
    connection_pool.check_connection = False
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    await conn.connect()
    try:
        await conn.send_command("PING")
        with mock.patch.object(
            conn, "_read_response_from_parser", side_effect=KeyboardInterrupt
        ):
            with pytest.raises(KeyboardInterrupt):
                await conn.read_response()
        assert conn._reader is None
    finally:
        await conn.disconnect()


def _fake_writer():
    writer = mock.Mock()
    writer.transport.is_closing.return_value = False
    writer.drain = mock.AsyncMock()
    writer.wait_closed = mock.AsyncMock()
    return writer


def _connect_with(conn, writers):
    """Make ``conn._connect`` open the next of ``writers`` as its socket."""
    writers = iter(writers)

    async def connect():
        conn._reader = mock.Mock()
        conn._writer = next(writers)

    conn._connect = mock.AsyncMock(side_effect=connect)


def _replicas(*addresses):
    async def rotate_slaves():
        for address in addresses:
            yield address

    return rotate_slaves


@pytest.mark.fixed_client
async def test_connect_runs_the_handshake_again_on_the_kept_socket():
    """
    An auth error keeps the socket. The next connect still asks Sentinel for
    the master, and runs the handshake on the kept socket when the master is
    the same.
    """
    connection_pool = mock.Mock()
    connection_pool.is_master = True
    connection_pool.get_master_address = mock.AsyncMock(
        return_value=("localhost", 6379)
    )
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    writer = _fake_writer()
    conn._reader = mock.Mock()
    conn._writer = writer
    conn._needs_auth = True
    conn._connect = mock.AsyncMock()
    conn.on_connect_check_health = mock.AsyncMock()

    try:
        await conn.connect()

        connection_pool.get_master_address.assert_awaited_once()
        conn._connect.assert_not_called()
        conn.on_connect_check_health.assert_awaited_once_with(
            check_health=connection_pool.check_connection
        )
        assert conn._writer is writer
        assert not conn._needs_auth
    finally:
        await conn.disconnect()


@pytest.mark.fixed_client
async def test_connect_opens_a_socket_for_a_moved_master():
    """A socket kept after an auth error is dropped once the master moves."""
    connection_pool = mock.Mock()
    connection_pool.is_master = True
    connection_pool.get_master_address = mock.AsyncMock(
        return_value=("new-master", 6380)
    )
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    old_writer, new_writer = _fake_writer(), _fake_writer()
    conn._reader = mock.Mock()
    conn._writer = old_writer
    conn._needs_auth = True
    _connect_with(conn, [new_writer])
    conn.on_connect_check_health = mock.AsyncMock()

    try:
        await conn.connect()

        old_writer.close.assert_called_once()
        conn._connect.assert_awaited_once()
        assert conn._writer is new_writer
        assert (conn.host, conn.port) == ("new-master", 6380)
    finally:
        await conn.disconnect()


@pytest.mark.fixed_client
async def test_replica_rotation_continues_after_every_replica_rejected():
    """
    When every replica rejects the AUTH, the last one keeps its socket. The
    next connect still rotates through the replicas, so a replica that
    accepts the credentials again is found.
    """
    connection_pool = mock.Mock()
    connection_pool.is_master = False
    connection_pool.rotate_slaves = _replicas(("replica-1", 6379), ("replica-2", 6379))
    conn = SentinelManagedConnection(
        connection_pool=connection_pool, retry=Retry(NoBackoff(), 0)
    )
    writers = [_fake_writer(), _fake_writer(), _fake_writer()]
    _connect_with(conn, writers)
    rejected = AuthenticationError("WRONGPASS")
    conn.on_connect_check_health = mock.AsyncMock(
        side_effect=[rejected, rejected, None]
    )

    try:
        with pytest.raises(SlaveNotFoundError):
            await conn.connect()
        assert conn._writer is writers[1]

        await conn.connect()

        assert conn._connect.await_count == 3
        writers[1].close.assert_called_once()
        assert conn._writer is writers[2]
        assert (conn.host, conn.port) == ("replica-1", 6379)
    finally:
        await conn.disconnect()


@pytest.mark.fixed_client
async def test_replica_rotation_opens_a_socket_for_the_next_replica():
    """
    A replica that rejects the AUTH keeps its socket. Rotating on to the next
    replica must not run the handshake on that socket, but open its own.
    """
    connection_pool = mock.Mock()
    connection_pool.is_master = False
    connection_pool.rotate_slaves = _replicas(("replica-1", 6379), ("replica-2", 6379))
    conn = SentinelManagedConnection(
        connection_pool=connection_pool, retry=Retry(NoBackoff(), 0)
    )
    first_writer, second_writer = _fake_writer(), _fake_writer()
    _connect_with(conn, [first_writer, second_writer])
    conn.on_connect_check_health = mock.AsyncMock(
        side_effect=[AuthenticationError("WRONGPASS"), None]
    )

    try:
        await conn.connect()

        assert conn._connect.await_count == 2
        first_writer.close.assert_called_once()
        assert conn._writer is second_writer
        assert (conn.host, conn.port) == ("replica-2", 6379)
    finally:
        await conn.disconnect()


@pytest.mark.fixed_client
async def test_replica_rotation_continues_on_timeout_and_closes_generator():
    rotator = _replicas(("replica-1", 6379), ("replica-2", 6379), ("replica-3", 6379))()
    pool = mock.Mock(is_master=False, rotate_slaves=lambda: rotator)
    conn = SentinelManagedConnection(connection_pool=pool, retry=Retry(NoBackoff(), 0))
    conn._connect = mock.AsyncMock(side_effect=[asyncio.TimeoutError, None])
    conn.on_connect_check_health = mock.AsyncMock()

    await conn.connect()
    assert (conn.host, conn.port) == ("replica-2", 6379)
    assert rotator.ag_frame is None


DEMOTION_ERROR = (
    "UNBLOCKED force unblock from blocking operation, "
    "instance state changed (master -> replica?)"
)


async def _demoted_master_connection(connect_args):
    connection_pool = mock.AsyncMock()
    connection_pool.get_master_address = mock.AsyncMock(
        return_value=(connect_args["host"], connect_args["port"])
    )
    connection_pool.is_master = True
    connection_pool.check_connection = False
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    await conn.connect()
    return conn


@pytest.mark.fixed_client
async def test_unblocked_by_demotion_is_a_connection_error(connect_args):
    """
    Mirror of the sync test: a master demoted to a replica unblocks blocked
    clients with UNBLOCKED and closes the connection, which means the same as
    READONLY for a master connection.
    """
    conn = await _demoted_master_connection(connect_args)
    try:
        await conn.send_command("PING")
        unblocked = ResponseError(DEMOTION_ERROR)
        with (
            mock.patch.object(
                conn, "_read_response_from_parser", return_value=unblocked
            ),
            mock.patch(
                "redis.asyncio.connection.record_connection_closed",
                new_callable=mock.AsyncMock,
            ) as closed,
        ):
            with pytest.raises(ConnectionError) as e:
                await conn.read_response()
        assert str(e.value) == "The previous master is now a slave"
        assert not conn.is_connected
        # The close is recorded as one the error caused
        closed.assert_awaited_once_with(
            close_reason=CloseReason.ERROR,
            error_type=unblocked,
            otel_config=conn.otel_config,
        )
    finally:
        await conn.disconnect()


@pytest.mark.fixed_client
async def test_unblocked_by_demotion_on_a_replica_connection_is_raised(
    connect_args,
):
    conn = await _demoted_master_connection(connect_args)
    conn.connection_pool.is_master = False
    try:
        await conn.send_command("PING")
        with mock.patch.object(
            conn,
            "_read_response_from_parser",
            return_value=ResponseError(DEMOTION_ERROR),
        ):
            with pytest.raises(ResponseError) as e:
                await conn.read_response()
        assert not isinstance(e.value, ConnectionError)
        assert conn.is_connected
    finally:
        await conn.disconnect()


@pytest.mark.fixed_client
@pytest.mark.onlynoncluster
async def test_client_unblock_error_is_not_a_demotion(connect_args):
    """
    Mirror of the sync test: CLIENT UNBLOCK ... ERROR also answers UNBLOCKED,
    with another message. The server did not change role, so the error must
    reach the caller.
    """
    conn = await _demoted_master_connection(connect_args)
    admin = redis.asyncio.Redis(host=connect_args["host"], port=connect_args["port"])
    try:
        await conn.send_command("CLIENT", "ID")
        client_id = await conn.read_response()
        await conn.send_command("BLPOP", "redis-py:unblocked-test", 5)
        unblocked = False
        for _ in range(50):
            if await admin.client_unblock(client_id, error=True):
                unblocked = True
                break
            await asyncio.sleep(0.01)
        assert unblocked
        with pytest.raises(ResponseError) as e:
            await conn.read_response()
        assert str(e.value).startswith("UNBLOCKED client unblocked")
        assert not isinstance(e.value, ConnectionError)
    finally:
        await admin.aclose()
        await conn.disconnect()


@pytest.mark.fixed_client
@pytest.mark.parametrize("block_time", [None, 2.5])
async def test_read_response_block_time_passed_through(block_time):
    """The block time of a blocking command (#2807) reaches the parent, and only
    when there is one."""
    connection_pool = mock.AsyncMock()
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    extra = {} if block_time is None else {"_block_time": block_time}

    with mock.patch.object(
        SentinelManagedConnection.__bases__[0],
        "read_response",
        new_callable=mock.AsyncMock,
        return_value=b"OK",
    ) as mock_read_response:
        assert await conn.read_response(_block_time=block_time) == b"OK"
        mock_read_response.assert_awaited_once_with(
            disable_decoding=False,
            timeout=None,
            disconnect_on_error=True,
            push_request=False,
            **extra,
        )
