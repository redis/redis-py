import itertools
import socket
import time

import pytest

import redis
from redis.connection import Connection
from redis.retry import Retry
from redis.sentinel import (
    SentinelConnectionPool,
    SentinelManagedConnection,
    SlaveNotFoundError,
)
from redis.backoff import NoBackoff
from redis.observability.metrics import CloseReason
from redis.utils import SENTINEL
from unittest import mock

from tests.conftest import skip_if_redis_enterprise

# Redis Enterprise has no Sentinel.
pytestmark = skip_if_redis_enterprise()


@pytest.mark.fixed_client
def test_connect_retry_on_timeout_error(master_host):
    """Test that the _connect function is retried in case of a timeout"""
    connection_pool = mock.Mock()
    connection_pool.get_master_address = mock.Mock(
        return_value=(master_host[0], master_host[1])
    )
    conn = SentinelManagedConnection(
        retry_on_timeout=True,
        retry=Retry(NoBackoff(), 3),
        connection_pool=connection_pool,
    )
    origin_connect = conn._connect
    conn._connect = mock.Mock()

    def mock_connect():
        # connect only on the last retry
        if conn._connect.call_count <= 2:
            raise socket.timeout
        else:
            return origin_connect()

    conn._connect.side_effect = mock_connect
    conn.connect()
    assert conn._connect.call_count == 3
    assert connection_pool.get_master_address.call_count == 3
    conn.disconnect()


@pytest.mark.fixed_client
def test_connect_runs_the_handshake_again_on_the_kept_socket():
    """
    An auth error keeps the socket. The next connect still asks Sentinel for
    the master, and runs the handshake on the kept socket when the master is
    the same.
    """
    connection_pool = mock.Mock()
    connection_pool.is_master = True
    connection_pool.get_master_address.return_value = ("localhost", 6379)
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    sock = mock.Mock()
    conn._sock = sock
    conn._needs_auth = True
    conn._connect = mock.Mock()
    conn.on_connect_check_health = mock.Mock()

    try:
        conn.connect()

        connection_pool.get_master_address.assert_called_once()
        conn._connect.assert_not_called()
        conn.on_connect_check_health.assert_called_once_with(
            check_health=connection_pool.check_connection
        )
        assert conn._sock is sock
        assert not conn._needs_auth
    finally:
        conn.disconnect()


@pytest.mark.fixed_client
def test_connect_opens_a_socket_for_a_moved_master():
    """A socket kept after an auth error is dropped once the master moves."""
    connection_pool = mock.Mock()
    connection_pool.is_master = True
    connection_pool.get_master_address.return_value = ("new-master", 6380)
    conn = SentinelManagedConnection(connection_pool=connection_pool)
    old_sock, new_sock = mock.Mock(), mock.Mock()
    conn._sock = old_sock
    conn._needs_auth = True
    conn._connect = mock.Mock(return_value=new_sock)
    conn.on_connect_check_health = mock.Mock()

    try:
        conn.connect()

        old_sock.close.assert_called_once()
        conn._connect.assert_called_once()
        assert conn._sock is new_sock
        assert (conn.host, conn.port) == ("new-master", 6380)
    finally:
        conn.disconnect()


@pytest.mark.fixed_client
def test_replica_rotation_continues_after_every_replica_rejected():
    """
    When every replica rejects the AUTH, the last one keeps its socket. The
    next connect still rotates through the replicas, so a replica that
    accepts the credentials again is found.
    """
    connection_pool = mock.Mock()
    connection_pool.is_master = False
    connection_pool.rotate_slaves.side_effect = lambda: iter(
        [("replica-1", 6379), ("replica-2", 6379)]
    )
    conn = SentinelManagedConnection(
        connection_pool=connection_pool, retry=Retry(NoBackoff(), 0)
    )
    socks = [mock.Mock(), mock.Mock(), mock.Mock()]
    conn._connect = mock.Mock(side_effect=socks)
    rejected = redis.AuthenticationError("WRONGPASS")
    conn.on_connect_check_health = mock.Mock(side_effect=[rejected, rejected, None])

    try:
        with pytest.raises(SlaveNotFoundError):
            conn.connect()
        assert conn._sock is socks[1]

        conn.connect()

        assert conn._connect.call_count == 3
        socks[1].close.assert_called_once()
        assert conn._sock is socks[2]
        assert (conn.host, conn.port) == ("replica-1", 6379)
    finally:
        conn.disconnect()


@pytest.mark.fixed_client
def test_replica_rotation_opens_a_socket_for_the_next_replica():
    """
    A replica that rejects the AUTH keeps its socket. Rotating on to the next
    replica must not run the handshake on that socket, but open its own.
    """
    connection_pool = mock.Mock()
    connection_pool.is_master = False
    connection_pool.rotate_slaves.return_value = iter(
        [("replica-1", 6379), ("replica-2", 6379)]
    )
    conn = SentinelManagedConnection(
        connection_pool=connection_pool, retry=Retry(NoBackoff(), 0)
    )
    first_sock, second_sock = mock.Mock(), mock.Mock()
    conn._connect = mock.Mock(side_effect=[first_sock, second_sock])
    conn.on_connect_check_health = mock.Mock(
        side_effect=[redis.AuthenticationError("WRONGPASS"), None]
    )

    try:
        conn.connect()

        assert conn._connect.call_count == 2
        first_sock.close.assert_called_once()
        assert conn._sock is second_sock
        assert (conn.host, conn.port) == ("replica-2", 6379)
    finally:
        conn.disconnect()


@pytest.mark.fixed_client
def test_replica_rotation_continues_on_timeout_error():
    pool = mock.Mock(is_master=False)
    pool.rotate_slaves.return_value = iter([("replica-1", 6379), ("replica-2", 6379)])
    conn = SentinelManagedConnection(connection_pool=pool, retry=Retry(NoBackoff(), 0))
    conn._connect = mock.Mock(side_effect=[socket.timeout, mock.Mock()])
    conn.on_connect_check_health = mock.Mock()

    try:
        conn.connect()
        assert (conn.host, conn.port) == ("replica-2", 6379)
    finally:
        conn.disconnect()


@pytest.mark.fixed_client
class TestSentinelManagedConnectionReconnect:
    """
    send_packed_command() reconnects a connection that lost its socket, as a
    retry after a disconnect does. The new socket must go where Sentinel says,
    not to the previous address, which may now be a replica.
    """

    def _connection(
        self, connection_class=SentinelManagedConnection, host="old-master"
    ):
        connection_pool = mock.Mock()
        connection_pool.is_master = True
        connection_pool.check_connection = True
        connection_pool.get_master_address.return_value = ("new-master", 6379)
        return connection_class(
            host=host,
            port=6379,
            retry=Retry(NoBackoff(), 2),
            connection_pool=connection_pool,
        )

    def _record_connects(self, failures=0):
        """Patch the socket connect to record the address and health check."""
        connects = []

        def connect_check_health(conn, check_health=True, retry_socket_connect=True):
            connects.append((conn.host, conn.port, check_health))
            if len(connects) <= failures:
                raise redis.ConnectionError("Connection refused")
            conn._sock = mock.Mock()

        patch = mock.patch.object(
            Connection, "connect_check_health", connect_check_health
        )
        return connects, patch

    def test_send_command_reconnects_to_the_current_master(self):
        """
        The reconnect also keeps the health check off, even when the pool checks
        connections, so that a failing health check cannot recurse into another
        reconnect.
        """
        conn = self._connection()
        connects, patch = self._record_connects()
        try:
            with patch:
                conn.send_command("PING")
            assert connects == [("new-master", 6379, False)]
        finally:
            conn.disconnect()

    def test_each_connect_attempt_asks_sentinel(self):
        conn = self._connection()
        conn.connection_pool.get_master_address.side_effect = [
            ("master-1", 6379),
            ("master-2", 6379),
            ("new-master", 6379),
        ]
        connects, patch = self._record_connects(failures=2)
        try:
            with patch:
                conn.connect()
            assert connects == [
                ("master-1", 6379, True),
                ("master-2", 6379, True),
                ("new-master", 6379, True),
            ]
        finally:
            conn.disconnect()

    def test_send_command_reconnect_is_retried_by_the_caller(self):
        """
        The reconnect of send_command() makes one attempt, and the retry loop
        around the command, as in Redis._execute_command(), retries it: one
        Sentinel lookup per retry, not a retry loop nested in each one.
        """
        conn = self._connection()
        connects, patch = self._record_connects(failures=10)
        try:
            with patch, pytest.raises(redis.ConnectionError):
                conn.retry.call_with_retry(
                    lambda: conn.send_command("PING"),
                    lambda error: conn.disconnect(),
                )
            assert connects == [("new-master", 6379, False)] * 3
        finally:
            conn.disconnect()

    def test_failed_attempt_disconnects_before_the_retry(self):
        """
        A connect callback can fail after the socket is open. The retry must
        record the close as an error and reconnect, which runs the callbacks
        again, rather than return on the open socket.
        """
        conn = self._connection()
        connects = []
        failure = redis.ConnectionError("Connect callback failed")

        def connect_check_health(conn, check_health=True, retry_socket_connect=True):
            connects.append((conn.host, conn.port))
            conn._sock = mock.Mock()
            if len(connects) == 1:
                raise failure

        try:
            with (
                mock.patch.object(
                    Connection, "connect_check_health", connect_check_health
                ),
                mock.patch("redis.connection.record_connection_closed") as closed,
            ):
                conn.connect()
            assert connects == [("new-master", 6379), ("new-master", 6379)]
            closed.assert_called_once_with(
                close_reason=CloseReason.ERROR,
                error_type=failure,
                otel_config=mock.ANY,
            )
        finally:
            conn.disconnect()

    def test_replica_reconnect_rotates_through_sentinel_replicas(self):
        conn = self._connection(host="old-replica")
        conn.connection_pool.is_master = False
        conn.connection_pool.rotate_slaves.side_effect = lambda: iter(
            [("replica-1", 6379), ("replica-2", 6379)]
        )
        connects, patch = self._record_connects(failures=1)
        try:
            with patch:
                conn.send_command("PING")
            assert connects == [
                ("replica-1", 6379, False),
                ("replica-2", 6379, False),
            ]
        finally:
            conn.disconnect()

    def test_failed_replica_is_disconnected_before_the_next_one(self):
        """
        A connect callback can fail after the replica's socket is open. The
        next replica closes that socket and opens its own, so the command does
        not run on the failed replica.
        """
        conn = self._connection(host="old-replica")
        conn.connection_pool.is_master = False
        conn.connection_pool.rotate_slaves.side_effect = lambda: iter(
            [("replica-1", 6379), ("replica-2", 6379)]
        )
        socks = []

        def connect_check_health(conn, check_health=True, retry_socket_connect=True):
            if conn._sock:
                return
            conn._sock = mock.Mock()
            socks.append(((conn.host, conn.port), conn._sock))
            if len(socks) == 1:
                raise redis.ConnectionError("Connect callback failed")

        try:
            with mock.patch.object(
                Connection, "connect_check_health", connect_check_health
            ):
                conn.send_command("PING")
            [(first_address, first_sock), (second_address, second_sock)] = socks
            assert first_address == ("replica-1", 6379)
            assert second_address == ("replica-2", 6379)
            first_sock.close.assert_called_once()
            assert conn._sock is second_sock
        finally:
            conn.disconnect()

    @pytest.mark.parametrize(
        "reconnect, check_health",
        [
            (lambda conn: conn.send_command("PING"), False),
            (lambda conn: conn.connect(), True),
        ],
        ids=["send_command", "connect"],
    )
    def test_subclass_override_sees_every_connect(self, reconnect, check_health):
        calls = []

        class TracingConnection(SentinelManagedConnection):
            def connect_check_health(
                self, check_health=True, retry_socket_connect=True
            ):
                calls.append(retry_socket_connect)
                super().connect_check_health(check_health, retry_socket_connect)

        conn = self._connection(connection_class=TracingConnection)
        connects, patch = self._record_connects()
        try:
            with patch:
                reconnect(conn)
            assert calls == [True, False]
            assert connects == [("new-master", 6379, check_health)]
        finally:
            conn.disconnect()


@pytest.mark.fixed_client
class TestSentinelManagedConnectionReadResponseTimeout:
    """
    Tests for timeout parameter propagation in SentinelManagedConnection.read_response().
    """

    def test_read_response_accepts_timeout_parameter(self, master_host):
        """
        Test that SentinelManagedConnection.read_response() accepts a timeout parameter.
        """
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        conn = SentinelManagedConnection(connection_pool=connection_pool)

        # Mock the parent class's read_response to verify timeout is passed
        with mock.patch.object(
            SentinelManagedConnection.__bases__[0],
            "read_response",
            return_value=b"OK",
        ) as mock_read_response:
            conn.read_response(timeout=0.5)
            mock_read_response.assert_called_once_with(
                disable_decoding=False,
                timeout=0.5,
                disconnect_on_error=True,
                push_request=False,
            )

    def test_read_response_timeout_default_is_sentinel(self, master_host):
        """
        Test that the default timeout value is SENTINEL (not modified).
        """
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        conn = SentinelManagedConnection(connection_pool=connection_pool)

        # Mock the parent class's read_response to verify default timeout
        with mock.patch.object(
            SentinelManagedConnection.__bases__[0],
            "read_response",
            return_value=b"OK",
        ) as mock_read_response:
            conn.read_response()
            mock_read_response.assert_called_once_with(
                disable_decoding=False,
                timeout=SENTINEL,
                disconnect_on_error=True,
                push_request=False,
            )

    def test_read_response_timeout_none_passed_through(self, master_host):
        """
        Test that timeout=None is passed through (for blocking behavior).
        """
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        conn = SentinelManagedConnection(connection_pool=connection_pool)

        # Mock the parent class's read_response to verify timeout=None is passed
        with mock.patch.object(
            SentinelManagedConnection.__bases__[0],
            "read_response",
            return_value=b"OK",
        ) as mock_read_response:
            conn.read_response(timeout=None)
            mock_read_response.assert_called_once_with(
                disable_decoding=False,
                timeout=None,
                disconnect_on_error=True,
                push_request=False,
            )

    def test_read_response_timeout_zero_passed_through(self, master_host):
        """
        Test that timeout=0 is passed through (for non-blocking behavior).
        """
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        conn = SentinelManagedConnection(connection_pool=connection_pool)

        # Mock the parent class's read_response to verify timeout=0 is passed
        with mock.patch.object(
            SentinelManagedConnection.__bases__[0],
            "read_response",
            return_value=b"OK",
        ) as mock_read_response:
            conn.read_response(timeout=0)
            mock_read_response.assert_called_once_with(
                disable_decoding=False,
                timeout=0,
                disconnect_on_error=True,
                push_request=False,
            )

    def test_read_response_all_parameters_passed_through(self, master_host):
        """
        Test that all parameters including timeout are correctly passed to parent.
        """
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        conn = SentinelManagedConnection(connection_pool=connection_pool)

        # Mock the parent class's read_response to verify all params
        with mock.patch.object(
            SentinelManagedConnection.__bases__[0],
            "read_response",
            return_value=b"OK",
        ) as mock_read_response:
            conn.read_response(
                disable_decoding=True,
                timeout=1.5,
                disconnect_on_error=True,
                push_request=True,
            )
            mock_read_response.assert_called_once_with(
                disable_decoding=True,
                timeout=1.5,
                disconnect_on_error=True,
                push_request=True,
            )

    def test_read_response_block_time_passed_through(self, master_host):
        """
        Test that the block time of a blocking command (#2807) reaches the parent.
        """
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        conn = SentinelManagedConnection(connection_pool=connection_pool)

        with mock.patch.object(
            SentinelManagedConnection.__bases__[0],
            "read_response",
            return_value=b"OK",
        ) as mock_read_response:
            conn.read_response(_block_time=2.5)
            mock_read_response.assert_called_once_with(
                disable_decoding=False,
                timeout=SENTINEL,
                disconnect_on_error=True,
                push_request=False,
                _block_time=2.5,
            )


@pytest.mark.fixed_client
class TestSentinelManagedConnectionDisconnectOnError:
    """
    Tests for the disconnect-on-error behaviour of
    SentinelManagedConnection.read_response().

    These assert on the socket state and on the next reply rather than on the
    arguments forwarded to the base class, so they observe what the flag
    actually does.
    """

    def _connect(self, master_host):
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        connection_pool.check_connection = False
        conn = SentinelManagedConnection(connection_pool=connection_pool)
        conn.connect()
        return conn

    def test_base_exception_during_read_disconnects(self, master_host):
        """
        A BaseException raised at the socket read leaves the reply unread, so
        the connection must be closed instead of being reused. See #1128.
        """
        conn = self._connect(master_host)
        try:
            conn.send_command("PING")
            with mock.patch.object(
                conn._parser, "read_response", side_effect=KeyboardInterrupt
            ):
                with pytest.raises(KeyboardInterrupt):
                    conn.read_response()
            assert conn._sock is None
        finally:
            conn.disconnect()

    def test_reply_after_interrupted_read_is_not_stale(self, master_host):
        """
        The next command on a reused connection must get its own reply, not the
        reply left in the socket buffer by the interrupted one.
        """
        conn = self._connect(master_host)
        try:
            conn.send_command("ECHO", "interrupted")
            with mock.patch.object(
                conn._parser, "read_response", side_effect=KeyboardInterrupt
            ):
                with pytest.raises(KeyboardInterrupt):
                    conn.read_response()

            conn.send_command("PING")
            assert conn.read_response() == b"PONG"
        finally:
            conn.disconnect()

    def test_interrupted_transaction_does_not_recycle_a_desynced_connection(
        self, master_host
    ):
        """
        _execute_transaction reads the MULTI reply, one reply per queued
        command, then EXEC. A BaseException part way through that loop strands
        the rest: Retry does not treat it as retryable, execute() catches only
        Exception, and reset() disconnects only while watching, so the
        connection is released straight back to the pool. Whatever comes out of
        the pool next must not be holding those unread replies.
        """
        # The real pool class, so the release path under test is the production
        # one. Only discover_master is reached, so no live Sentinel is needed.
        sentinel_manager = mock.Mock()
        sentinel_manager.discover_master = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        pool = SentinelConnectionPool("mymaster", sentinel_manager)

        conn = pool.get_connection()
        pipe = redis.Redis(connection_pool=pool).pipeline(transaction=True)
        # Hand the pipeline the connection we hold, so it is the pool's own
        # checked-out connection that gets released at the end of execute().
        pipe.connection = conn
        pipe.echo("first").echo("second").echo("third")

        real_read = conn._parser.read_response
        reads = itertools.count()

        def interrupt_third_read(*args, **kwargs):
            # MULTI, then "first" - the interrupt lands with "second", "third"
            # and the EXEC reply still queued in the socket.
            if next(reads) == 2:
                raise KeyboardInterrupt
            return real_read(*args, **kwargs)

        with mock.patch.object(
            conn._parser, "read_response", side_effect=interrupt_third_read
        ):
            with pytest.raises(KeyboardInterrupt):
                pipe.execute()

        reused = pool.get_connection()
        assert reused is conn
        try:
            reused.send_command("ECHO", "after")
            assert reused.read_response() == b"after"
        finally:
            reused.disconnect()

    def test_explicit_disconnect_on_error_false_is_honoured(self, master_host):
        """
        PubSub reads pass disconnect_on_error=False on purpose; an explicit
        False must still keep the connection open.
        """
        conn = self._connect(master_host)
        try:
            conn.send_command("PING")
            with mock.patch.object(
                conn._parser, "read_response", side_effect=KeyboardInterrupt
            ):
                with pytest.raises(KeyboardInterrupt):
                    conn.read_response(disconnect_on_error=False)
            assert conn._sock is not None
        finally:
            conn.disconnect()


DEMOTION_ERROR = (
    "UNBLOCKED force unblock from blocking operation, "
    "instance state changed (master -> replica?)"
)


@pytest.mark.fixed_client
class TestSentinelManagedConnectionDemotedMaster:
    """
    A master that becomes a replica, for instance during a coordinated
    failover, answers every client blocked on BLPOP/BRPOP/XREAD... with an
    UNBLOCKED error and closes the connection. For a master connection this
    means the same as READONLY: the master moved.
    """

    def _connect(self, master_host):
        connection_pool = mock.Mock()
        connection_pool.get_master_address = mock.Mock(
            return_value=(master_host[0], master_host[1])
        )
        connection_pool.is_master = True
        connection_pool.check_connection = False
        conn = SentinelManagedConnection(connection_pool=connection_pool)
        conn.connect()
        return conn

    def test_unblocked_by_demotion_is_a_connection_error(self, master_host):
        conn = self._connect(master_host)
        try:
            conn.send_command("PING")
            unblocked = redis.ResponseError(DEMOTION_ERROR)
            with (
                mock.patch.object(
                    conn._parser, "read_response", return_value=unblocked
                ),
                mock.patch("redis.connection.record_connection_closed") as closed,
            ):
                with pytest.raises(redis.ConnectionError) as e:
                    conn.read_response()
            assert str(e.value) == "The previous master is now a slave"
            assert conn._sock is None
            # The close is recorded as one the error caused
            closed.assert_called_once_with(
                close_reason=CloseReason.ERROR,
                error_type=unblocked,
                otel_config=conn.otel_config,
            )
        finally:
            conn.disconnect()

    def test_unblocked_by_demotion_on_a_replica_connection_is_raised(self, master_host):
        conn = self._connect(master_host)
        conn.connection_pool.is_master = False
        try:
            conn.send_command("PING")
            with mock.patch.object(
                conn._parser,
                "read_response",
                return_value=redis.ResponseError(DEMOTION_ERROR),
            ):
                with pytest.raises(redis.ResponseError) as e:
                    conn.read_response()
            assert not isinstance(e.value, redis.ConnectionError)
            assert conn._sock is not None
        finally:
            conn.disconnect()

    @pytest.mark.onlynoncluster
    def test_client_unblock_error_is_not_a_demotion(self, master_host):
        """
        CLIENT UNBLOCK ... ERROR also answers UNBLOCKED, with another message:
        the server did not change role, so the error must reach the caller.
        """
        conn = self._connect(master_host)
        admin = redis.Redis(host=master_host[0], port=master_host[1])
        try:
            conn.send_command("CLIENT", "ID")
            client_id = conn.read_response()
            conn.send_command("BLPOP", "redis-py:unblocked-test", 5)
            unblocked = False
            for _ in range(50):
                if admin.client_unblock(client_id, error=True):
                    unblocked = True
                    break
                time.sleep(0.01)
            assert unblocked
            with pytest.raises(redis.ResponseError) as e:
                conn.read_response()
            assert str(e.value).startswith("UNBLOCKED client unblocked")
            assert not isinstance(e.value, redis.ConnectionError)
        finally:
            admin.close()
            conn.disconnect()
