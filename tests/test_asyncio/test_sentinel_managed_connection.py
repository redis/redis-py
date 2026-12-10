import asyncio
import socket
from unittest import mock

import pytest
import redis.asyncio
from redis.asyncio.connection import Connection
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
class TestSentinelManagedConnectionReconnect:
    """
    Mirror of the sync tests: a connection that lost its socket must reconnect
    where Sentinel says, not to the previous address, which may now be a
    replica.
    """

    def _connection(
        self, connection_class=SentinelManagedConnection, host="old-master"
    ):
        connection_pool = mock.Mock()
        connection_pool.is_master = True
        connection_pool.check_connection = True
        connection_pool.get_master_address = mock.AsyncMock(
            return_value=("new-master", 6379)
        )
        return connection_class(
            host=host,
            port=6379,
            retry=Retry(NoBackoff(), 2),
            connection_pool=connection_pool,
        )

    @staticmethod
    def _open_socket(conn):
        conn._reader = mock.Mock()
        conn._writer = mock.Mock(drain=mock.AsyncMock(), wait_closed=mock.AsyncMock())
        conn._writer.transport.is_closing.return_value = False

    def _record_connects(self, failures=0):
        """Patch the socket connect to record the address and health check."""
        connects = []

        async def connect_check_health(
            conn, check_health=True, retry_socket_connect=True
        ):
            connects.append((conn.host, conn.port, check_health))
            if len(connects) <= failures:
                raise ConnectionError("Connection refused")
            self._open_socket(conn)

        patch = mock.patch.object(
            Connection, "connect_check_health", connect_check_health
        )
        return connects, patch

    async def test_send_command_reconnects_to_the_current_master(self):
        """
        The reconnect also keeps the health check off, even when the pool checks
        connections, so that a failing health check cannot recurse into another
        reconnect.
        """
        conn = self._connection()
        connects, patch = self._record_connects()
        try:
            with patch:
                await conn.send_command("PING")
            assert connects == [("new-master", 6379, False)]
        finally:
            await conn.disconnect()

    async def test_each_connect_attempt_asks_sentinel(self):
        conn = self._connection()
        conn.connection_pool.get_master_address.side_effect = [
            ("master-1", 6379),
            ("master-2", 6379),
            ("new-master", 6379),
        ]
        connects, patch = self._record_connects(failures=2)
        try:
            with patch:
                await conn.connect()
            assert connects == [
                ("master-1", 6379, True),
                ("master-2", 6379, True),
                ("new-master", 6379, True),
            ]
        finally:
            await conn.disconnect()

    async def test_send_command_reconnect_is_retried_by_the_caller(self):
        """
        Mirror of the sync test: the reconnect of send_command() makes one
        attempt, and the retry loop around the command retries it.
        """
        conn = self._connection()
        connects, patch = self._record_connects(failures=10)
        try:
            with patch, pytest.raises(ConnectionError):
                await conn.retry.call_with_retry(
                    lambda: conn.send_command("PING"),
                    lambda error: conn.disconnect(),
                )
            assert connects == [("new-master", 6379, False)] * 3
        finally:
            await conn.disconnect()

    async def test_failed_attempt_disconnects_before_the_retry(self):
        """
        Mirror of the sync test: a connect callback can fail after the socket is
        open, and the retry must record the close as an error and reconnect
        rather than return on the open socket.
        """
        conn = self._connection()
        connects = []
        failure = ConnectionError("Connect callback failed")

        async def connect_check_health(
            conn, check_health=True, retry_socket_connect=True
        ):
            connects.append((conn.host, conn.port))
            self._open_socket(conn)
            if len(connects) == 1:
                raise failure

        try:
            with (
                mock.patch.object(
                    Connection, "connect_check_health", connect_check_health
                ),
                mock.patch(
                    "redis.asyncio.connection.record_connection_closed",
                    new_callable=mock.AsyncMock,
                ) as closed,
            ):
                await conn.connect()
            assert connects == [("new-master", 6379), ("new-master", 6379)]
            closed.assert_awaited_once_with(
                close_reason=CloseReason.ERROR,
                error_type=failure,
                otel_config=mock.ANY,
            )
        finally:
            await conn.disconnect()

    async def test_replica_reconnect_rotates_through_sentinel_replicas(self):
        async def rotate_slaves():
            for replica in [("replica-1", 6379), ("replica-2", 6379)]:
                yield replica

        conn = self._connection(host="old-replica")
        conn.connection_pool.is_master = False
        conn.connection_pool.rotate_slaves = rotate_slaves
        connects, patch = self._record_connects(failures=1)
        try:
            with patch:
                await conn.send_command("PING")
            assert connects == [
                ("replica-1", 6379, False),
                ("replica-2", 6379, False),
            ]
        finally:
            await conn.disconnect()

    async def test_failed_replica_is_disconnected_before_the_next_one(self):
        """
        Mirror of the sync test: the next replica closes the socket of the
        failed one and opens its own.
        """

        async def rotate_slaves():
            for replica in [("replica-1", 6379), ("replica-2", 6379)]:
                yield replica

        conn = self._connection(host="old-replica")
        conn.connection_pool.is_master = False
        conn.connection_pool.rotate_slaves = rotate_slaves
        writers = []

        async def connect_check_health(
            conn, check_health=True, retry_socket_connect=True
        ):
            if conn.is_connected:
                return
            self._open_socket(conn)
            writers.append(((conn.host, conn.port), conn._writer))
            if len(writers) == 1:
                raise ConnectionError("Connect callback failed")

        try:
            with mock.patch.object(
                Connection, "connect_check_health", connect_check_health
            ):
                await conn.send_command("PING")
            [(first_address, first_writer), (second_address, second_writer)] = writers
            assert first_address == ("replica-1", 6379)
            assert second_address == ("replica-2", 6379)
            first_writer.close.assert_called_once()
            assert conn._writer is second_writer
        finally:
            await conn.disconnect()

    @pytest.mark.parametrize(
        "reconnect, check_health",
        [
            (lambda conn: conn.send_command("PING"), False),
            (lambda conn: conn.connect(), True),
        ],
        ids=["send_command", "connect"],
    )
    async def test_subclass_override_sees_every_connect(self, reconnect, check_health):
        calls = []

        class TracingConnection(SentinelManagedConnection):
            async def connect_check_health(
                self, check_health=True, retry_socket_connect=True
            ):
                calls.append(retry_socket_connect)
                await super().connect_check_health(check_health, retry_socket_connect)

        conn = self._connection(connection_class=TracingConnection)
        connects, patch = self._record_connects()
        try:
            with patch:
                await reconnect(conn)
            assert calls == [True, False]
            assert connects == [("new-master", 6379, check_health)]
        finally:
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
