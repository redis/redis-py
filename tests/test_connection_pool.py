import os
import queue
import re
import time
from contextlib import closing
from threading import Event, Thread
from unittest import mock
from unittest.mock import MagicMock

import pytest
import redis
from redis.cache import CacheConfig
from redis.commands.metadata import StaticMetadataResolver
from redis.connection import (
    CacheProxyConnection,
    Connection,
    ConnectionInterface,
    _re_auth_checkout_wait,
    to_bool,
)
from redis.event import (
    AfterConnectionReleasedEvent,
    EventDispatcher,
    EventListenerInterface,
)
from redis.maint_notifications import (
    MaintNotificationsConfig,
    MaintNotificationsPoolHandler,
)
from redis.backoff import NoBackoff
from redis.retry import Retry
from redis.utils import SSL_AVAILABLE

from .conftest import (
    RE_AUTH_CREDENTIALS,
    _get_client,
    skip_if_redis_enterprise,
    skip_if_resp_version,
    skip_if_server_version_lt,
)
from .test_pubsub import wait_for_message

if SSL_AVAILABLE:
    import ssl


def assert_kwargs_subset(actual, expected):
    """Assert ``expected`` is a subset of ``actual`` (keys present, values equal).

    Used by URL/kwargs parsing tests to remain agnostic of auto-injected
    connection-pool keys (e.g. maintenance-notifications fields added when
    the pool resolves to RESP3) without weakening parsing assertions.
    """
    for key, value in expected.items():
        assert key in actual, f"missing key {key!r} in {actual!r}"
        assert actual[key] == value, (
            f"value mismatch for {key!r}: {actual[key]!r} != {value!r}"
        )


class DummyConnection:
    description_format = "DummyConnection<>"

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.pid = os.getpid()
        self._sock = None
        self._needs_auth = True

    def connect(self):
        self._sock = mock.Mock()
        self._needs_auth = False

    def disconnect(self):
        self._sock = None
        self._needs_auth = True

    @property
    def is_connected(self) -> bool:
        return self._sock is not None

    def can_read(self, timeout: float = 0) -> bool:
        return False

    def should_reconnect(self):
        return False

    def re_auth(self):
        pass

    def set_re_auth_token(self, token):
        pass


class ConstructionFailure(Exception):
    """Raised by ``failing_connection_class`` instead of building a connection."""


def failing_connection_class(failures):
    """A ``DummyConnection`` whose constructor raises the first ``failures`` times."""
    remaining = [failures]

    class FailingConnection(DummyConnection):
        def __init__(self, **kwargs):
            if remaining[0] > 0:
                remaining[0] -= 1
                raise ConstructionFailure("could not build a connection")
            super().__init__(**kwargs)

    return FailingConnection


class TestConnectionPool:
    def get_pool(
        self,
        connection_kwargs=None,
        max_connections=None,
        connection_class=redis.Connection,
    ):
        connection_kwargs = connection_kwargs or {}
        pool = redis.ConnectionPool(
            connection_class=connection_class,
            max_connections=max_connections,
            **connection_kwargs,
        )
        return pool

    @pytest.mark.fixed_client
    def test_connection_creation(self):
        connection_kwargs = {
            "foo": "bar",
            "biz": "baz",
        }
        pool = self.get_pool(
            connection_kwargs=connection_kwargs, connection_class=DummyConnection
        )

        connection = pool.get_connection()
        assert isinstance(connection, DummyConnection)
        assert_kwargs_subset(connection.kwargs, connection_kwargs)

    def test_custom_connection_disables_maint_notifications(self):
        pool = redis.ConnectionPool(connection_class=DummyConnection)

        assert pool.maint_notifications_enabled() is None
        assert "maint_notifications_config" not in pool.connection_kwargs
        assert "maint_notifications_pool_handler" not in pool.connection_kwargs

    def test_custom_connection_rejects_enabled_maint_notifications_config(self):
        with pytest.raises(
            redis.RedisError,
            match=(
                "Maintenance notifications are not supported with .*DummyConnection"
            ),
        ):
            redis.ConnectionPool(
                connection_class=DummyConnection,
                maint_notifications_config=MaintNotificationsConfig(enabled=True),
            )

    @pytest.mark.fixed_client
    def test_closing(self):
        connection_kwargs = {"foo": "bar", "biz": "baz"}
        pool = redis.ConnectionPool(
            connection_class=DummyConnection,
            max_connections=None,
            **connection_kwargs,
        )
        with closing(pool):
            pass

    def test_multiple_connections(self, master_connection_kwargs):
        pool = self.get_pool(connection_kwargs=master_connection_kwargs)
        c1 = pool.get_connection()
        c2 = pool.get_connection()
        assert c1 != c2

    def test_max_connections(self, master_host):
        # Use DummyConnection to avoid actual connection to Redis
        # This prevents authentication issues and makes the test more reliable
        # while still properly testing the MaxConnectionsError behavior
        pool = self.get_pool(max_connections=2, connection_class=DummyConnection)
        pool.get_connection()
        pool.get_connection()
        with pytest.raises(redis.MaxConnectionsError):
            pool.get_connection()

    def test_capacity_survives_failed_connection_creation(self):
        pool = self.get_pool(
            max_connections=2, connection_class=failing_connection_class(2)
        )
        for _ in range(2):
            with pytest.raises(ConstructionFailure):
                pool.get_connection()

        c1 = pool.get_connection()
        c2 = pool.get_connection()
        assert c1 != c2
        with pytest.raises(redis.MaxConnectionsError):
            pool.get_connection()

    @pytest.mark.fixed_client
    @pytest.mark.parametrize("credentials, auth_args", RE_AUTH_CREDENTIALS)
    def test_re_auth_sends_what_the_credential_provider_passed(
        self, credentials, auth_args
    ):
        pool = self.get_pool(connection_class=DummyConnection)
        free = mock.Mock(
            spec=Connection, retry=Retry(NoBackoff(), 0), _needs_auth=False
        )
        in_use = mock.Mock(spec=Connection)
        pool._available_connections.append(free)
        pool._in_use_connections.add(in_use)

        pool.re_auth_callback(credentials)

        free.send_command.assert_called_once_with("AUTH", *auth_args)
        in_use.set_re_auth_token.assert_called_once_with(credentials)

    @pytest.mark.fixed_client
    def test_failed_re_auth_does_not_stop_the_other_connections(self):
        pool = self.get_pool(connection_class=DummyConnection)
        failing = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
        )
        failing.send_command.side_effect = redis.ConnectionError("broken")
        other = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
        )
        in_use = mock.Mock(spec=Connection)
        pool._available_connections.extend([failing, other])
        pool._in_use_connections.add(in_use)
        token = mock.Mock()
        token.try_get.return_value = "oid"
        token.get_value.return_value = "value"

        with pytest.raises(redis.ConnectionError, match="broken"):
            pool.re_auth_callback(token)

        other.send_command.assert_called_once_with("AUTH", "oid", "value")
        in_use.set_re_auth_token.assert_called_once_with(token)

    @pytest.mark.fixed_client
    def test_re_auth_continues_past_authentication_error(self):
        """
        One rejected AUTH does not stop the others: a standalone endpoint can
        front several proxies. The rejected connection keeps the token pending,
        in-use connections get it, and the rejection is raised at the end.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        failing = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 3),
            _needs_auth=False,
        )
        failing.read_response.side_effect = redis.AuthenticationError("expired")
        other = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
        )
        in_use = mock.Mock(spec=Connection)
        pool._available_connections.extend([failing, other])
        pool._in_use_connections.add(in_use)
        token = mock.Mock()
        token.try_get.return_value = "oid"
        token.get_value.return_value = "value"

        with pytest.raises(redis.AuthenticationError, match="expired"):
            pool.re_auth_callback(token)

        failing.read_response.assert_called_once()
        failing.set_re_auth_token.assert_called_once_with(token)
        other.send_command.assert_called_once_with("AUTH", "oid", "value")
        assert other.set_re_auth_token.call_args_list == [
            mock.call(token),
            mock.call(None),
        ]
        in_use.set_re_auth_token.assert_called_once_with(token)

    @pytest.mark.fixed_client
    def test_re_auth_sends_every_auth_before_reading_a_reply(self):
        """The replies arrive in about one round trip, not one per connection."""
        pool = self.get_pool(connection_class=DummyConnection)
        calls = mock.Mock()
        first = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        second = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        calls.attach_mock(first, "first")
        calls.attach_mock(second, "second")
        pool._available_connections.extend([first, second])
        token = mock.Mock()
        token.try_get.return_value = "oid"
        token.get_value.return_value = "value"

        pool.re_auth_callback(token)

        assert [
            name
            for name, _, _ in calls.mock_calls
            if name.endswith(("send_command", "read_response"))
        ] == [
            "first.send_command",
            "second.send_command",
            "first.read_response",
            "second.read_response",
        ]

    @pytest.mark.fixed_client
    def test_re_auth_does_not_connect_a_disconnected_free_connection(self):
        """It authenticates when it connects; connecting here would hold the lock."""
        pool = self.get_pool(connection_class=DummyConnection)
        disconnected = mock.Mock(spec=Connection, retry=Retry(NoBackoff(), 0))
        disconnected.is_connected = False
        pool._available_connections.append(disconnected)

        pool.re_auth_callback(mock.Mock())

        disconnected.send_command.assert_not_called()
        disconnected.set_re_auth_token.assert_not_called()

    @pytest.mark.fixed_client
    def test_re_auth_skips_a_free_connection_that_needs_the_handshake(self):
        """It authenticates in the handshake; running it here would hold the lock."""
        pool = self.get_pool(connection_class=DummyConnection)
        needs_auth = mock.Mock(
            spec=Connection, retry=Retry(NoBackoff(), 0), _needs_auth=True
        )
        needs_auth.is_connected = True
        pool._available_connections.append(needs_auth)

        pool.re_auth_callback(mock.Mock())

        needs_auth.send_command.assert_not_called()
        needs_auth.set_re_auth_token.assert_not_called()

    @pytest.mark.fixed_client
    def test_re_auth_reaches_a_plain_connection_interface_implementation(self):
        """One that does not track a handshake to run again still gets the AUTH."""

        class PlainConnection(ConnectionInterface):
            is_connected = True

            def __init__(self):
                self.pid = os.getpid()
                self.retry = Retry(NoBackoff(), 0)
                self.send_command = mock.Mock()
                self.read_response = mock.Mock(return_value=b"OK")
                self.set_re_auth_token = mock.Mock()

        pool = self.get_pool(connection_class=DummyConnection)
        conn = PlainConnection()
        pool._available_connections.append(conn)
        token = mock.Mock()
        token.try_get.return_value = "user"
        token.get_value.return_value = "token"

        pool.re_auth_callback(token)

        conn.send_command.assert_called_once_with("AUTH", "user", "token")

    @pytest.mark.fixed_client
    def test_interrupted_re_auth_disconnects_the_connections_with_unread_replies(
        self,
    ):
        """
        The AUTH replies not read yet would be read by the next command on
        those connections, as its own reply.
        """

        class Interrupt(BaseException):
            pass

        pool = self.get_pool(connection_class=DummyConnection)
        first = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        first.read_response.side_effect = Interrupt()
        second = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        pool._available_connections.extend([first, second])

        with pytest.raises(Interrupt):
            pool.re_auth_callback(mock.Mock())

        first.disconnect.assert_called_once()
        second.disconnect.assert_called_once()
        second.read_response.assert_not_called()
        # Both go back to the pool, disconnected.
        assert pool._available_connections == [first, second]
        assert not pool._in_use_connections

    @pytest.mark.fixed_client
    def test_re_auth_returns_each_connection_once_its_reply_is_read(self):
        """
        The pool lock is not held for the AUTH round trip, and a free
        connection can be checked out once its reply is read, while the other
        replies are still pending.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        first, second = (
            mock.Mock(
                spec=Connection,
                pid=os.getpid(),
                retry=Retry(NoBackoff(), 0),
                _needs_auth=False,
                **{
                    "should_reconnect.return_value": False,
                    "can_read.return_value": False,
                },
            )
            for _ in range(2)
        )
        pool._available_connections.extend([first, second])
        pool._created_connections = 2
        second_read = Event()
        second_reply = Event()
        errors = []

        def read_second_reply():
            second_read.set()
            assert second_reply.wait(timeout=5)
            return b"OK"

        def refresh():
            try:
                pool.re_auth_callback(token)
            except BaseException as error:
                errors.append(error)

        second.read_response.side_effect = read_second_reply
        token = mock.Mock()
        token.try_get.return_value = "oid"
        token.get_value.return_value = "value"

        refresher = Thread(target=refresh)
        refresher.start()
        try:
            assert second_read.wait(timeout=5)
            assert _lock_is_free(pool._lock)
            # second is still out for its AUTH round trip, and counts
            # against max_connections
            assert pool._in_use_connections == {second}
            assert pool.get_connection() is first
        finally:
            second_reply.set()
            refresher.join(timeout=5)

        assert not errors
        assert pool._available_connections == [second]
        assert pool._in_use_connections == {first}
        for connection in (first, second):
            connection.send_command.assert_called_once_with("AUTH", "oid", "value")
            connection.read_response.assert_called_once_with()

    @pytest.mark.fixed_client
    def test_an_older_re_auth_does_not_undo_a_newer_one(self):
        """
        A newer rotation that starts while an older one waits for an AUTH
        reply defers its token to that connection. The older one's success
        does not clear it.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        connection = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        pool._available_connections.append(connection)
        first_read = Event()
        first_reply = Event()
        errors = []

        def read_auth_response():
            first_read.set()
            assert first_reply.wait(timeout=5)
            return b"OK"

        def rotate(token):
            try:
                pool.re_auth_callback(token)
            except BaseException as error:
                errors.append(error)

        connection.read_response.side_effect = read_auth_response
        older = mock.Mock(**{"try_get.return_value": "default"})
        older.get_value.return_value = "older"
        newer = mock.Mock(**{"try_get.return_value": "default"})
        newer.get_value.return_value = "newer"

        first = Thread(target=rotate, args=(older,))
        first.start()
        try:
            assert first_read.wait(timeout=5)
            # The connection is out for the older AUTH, so the newer token is
            # deferred to it
            pool.re_auth_callback(newer)
        finally:
            first_reply.set()
            first.join(timeout=5)

        assert not errors
        connection.send_command.assert_called_once_with("AUTH", "default", "older")
        assert connection.set_re_auth_token.call_args_list[-1] == mock.call(newer)
        assert pool._available_connections == [connection]

    @staticmethod
    def _held_re_auth_connection(read_started, finish_read):
        """An idle connection whose AUTH reply is held until finish_read is set."""
        connection = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{
                "should_reconnect.return_value": False,
                "can_read.return_value": False,
            },
        )

        def read_auth_response():
            read_started.set()
            assert finish_read.wait(timeout=5)
            return b"OK"

        connection.read_response.side_effect = read_auth_response
        return connection

    @pytest.mark.fixed_client
    @pytest.mark.parametrize("max_connections", [None, 1], ids=["default", "at-limit"])
    def test_checkout_waits_for_a_connection_out_for_its_re_auth_reply(
        self, max_connections
    ):
        """
        It neither opens a connection that the pool would keep, nor raises
        MaxConnectionsError at the limit: it gets the connection back once its
        AUTH reply is read.
        """
        pool = self.get_pool(
            connection_class=DummyConnection, max_connections=max_connections
        )
        read_started = Event()
        finish_read = Event()
        connection = self._held_re_auth_connection(read_started, finish_read)
        pool._available_connections.append(connection)
        pool._created_connections = 1
        checkouts = []
        errors = []

        def run(target):
            try:
                result = target()
                if result is not None:
                    checkouts.append(result)
            except BaseException as error:
                errors.append(error)

        refresher = Thread(
            target=run, args=(lambda: pool.re_auth_callback(mock.Mock()),)
        )
        checker = Thread(target=run, args=(pool.get_connection,))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            checker.start()
            checker.join(timeout=0.1)
            # Waiting for the AUTH reply, with no connection opened
            assert checker.is_alive()
            assert pool._created_connections == 1
        finally:
            finish_read.set()
            refresher.join(timeout=5)
            if checker.ident is not None:
                checker.join(timeout=5)

        assert not errors
        assert checkouts == [connection]
        assert pool._created_connections == 1

    @pytest.mark.fixed_client
    def test_release_wakes_a_checkout_waiting_for_re_auth(self):
        pool = self.get_pool(connection_class=DummyConnection)
        read_started = Event()
        finish_read = Event()
        connection = self._held_re_auth_connection(read_started, finish_read)
        in_use = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            **{
                "should_reconnect.return_value": False,
                "can_read.return_value": False,
            },
        )
        pool._available_connections.append(connection)
        pool._in_use_connections.add(in_use)
        pool._created_connections = 2
        checkouts = []

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        checker = Thread(target=lambda: checkouts.append(pool.get_connection()))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            checker.start()
            checker.join(timeout=0.1)
            assert checker.is_alive()
            # The released connection serves the checkout before the AUTH
            # reply arrives
            pool.release(in_use)
            checker.join(timeout=5)
            assert checkouts == [in_use]
        finally:
            finish_read.set()
            refresher.join(timeout=5)
            if checker.ident is not None:
                checker.join(timeout=5)

        assert pool._created_connections == 2
        assert pool._available_connections == [connection]

    @pytest.mark.fixed_client
    def test_checkout_waits_for_re_auth_at_most_socket_timeout(self):
        pool = self.get_pool(
            connection_kwargs={"socket_timeout": 0.05},
            connection_class=DummyConnection,
        )
        read_started = Event()
        finish_read = Event()
        connection = self._held_re_auth_connection(read_started, finish_read)
        pool._available_connections.append(connection)
        pool._created_connections = 1

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            started = time.monotonic()
            # Then it opens a connection, as if none were out
            checked_out = pool.get_connection()
            elapsed = time.monotonic() - started
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        assert checked_out is not connection
        assert isinstance(checked_out, DummyConnection)
        assert 0.04 <= elapsed < 1
        assert pool._created_connections == 2

    @pytest.mark.parametrize(
        "socket_timeout, expected",
        [(None, 1.0), (5, 1.0), (0.2, 0.2)],
        ids=["no-socket-timeout", "long-socket-timeout", "short-socket-timeout"],
    )
    def test_re_auth_checkout_wait_never_exceeds_one_second(
        self, socket_timeout, expected
    ):
        assert _re_auth_checkout_wait(socket_timeout) == expected

    @pytest.mark.fixed_client
    def test_checkout_without_socket_timeout_still_stops_waiting_for_re_auth(self):
        """
        A read on a connection whose TCP state a load balancer dropped can take
        minutes to fail, so the checkout stops waiting even when no
        socket_timeout is set, and opens a connection.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        read_started = Event()
        finish_read = Event()
        connection = self._held_re_auth_connection(read_started, finish_read)
        pool._available_connections.append(connection)
        pool._created_connections = 1

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        with mock.patch("redis.connection._RE_AUTH_CHECKOUT_MAX_WAIT_SECONDS", 0.05):
            refresher.start()
            try:
                assert read_started.wait(timeout=5)
                started = time.monotonic()
                checked_out = pool.get_connection()
                elapsed = time.monotonic() - started
            finally:
                finish_read.set()
                refresher.join(timeout=5)

        assert checked_out is not connection
        assert isinstance(checked_out, DummyConnection)
        assert 0.04 <= elapsed < 1
        assert pool._created_connections == 2

    @pytest.mark.fixed_client
    def test_reset_does_not_strand_a_checkout_waiting_for_re_auth(self):
        """
        A reset() in the same process keeps the condition the checkout waits
        on, so the return of the rotation's connection still wakes it.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        read_started = Event()
        finish_read = Event()
        connection = self._held_re_auth_connection(read_started, finish_read)
        pool._available_connections.append(connection)
        pool._created_connections = 1
        checkouts = []

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        checker = Thread(target=lambda: checkouts.append(pool.get_connection()))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            checker.start()
            checker.join(timeout=0.1)
            assert checker.is_alive()
            pool.reset()
        finally:
            finish_read.set()
            refresher.join(timeout=5)
            if checker.ident is not None:
                # Woken by the return, well before the wait's one second limit
                checker.join(timeout=0.5)

        assert not checker.is_alive()
        # The pool no longer tracks the connection, so the checkout opens one
        assert len(checkouts) == 1
        assert checkouts[0] is not connection
        assert isinstance(checkouts[0], DummyConnection)

    @pytest.mark.fixed_client
    def test_re_auth_holds_the_pool_lock_when_the_pool_caches(self):
        """
        A cache hit drains the connection that stored the entry under the pool
        lock, and the drain reads ordinary replies too, so with a cache the
        AUTH reply is read under the pool lock.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        pool.cache = mock.Mock()
        connection = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        pool._available_connections.append(connection)
        lock_free = []

        def read_auth_response():
            lock_free.append(_lock_is_free(pool._lock))
            return b"OK"

        connection.read_response.side_effect = read_auth_response

        pool.re_auth_callback(mock.Mock())

        assert lock_free == [False]
        assert pool._available_connections == [connection]

    @pytest.mark.fixed_client
    def test_re_auth_restores_a_newer_token_after_a_reconnect(self):
        """
        A newer rotation that starts during the retry of an older AUTH defers
        its token. A reconnect in that retry runs the handshake, which clears
        the pending token, and the older AUTH then replaces the newer
        credentials, so the newer token is set pending again.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        connection = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 1),
            _needs_auth=False,
            **{
                "should_reconnect.return_value": False,
                "read_response.return_value": b"OK",
            },
        )
        pool._available_connections.append(connection)
        older = mock.Mock(**{"try_get.return_value": "default"})
        older.get_value.return_value = "older"
        newer = mock.Mock(**{"try_get.return_value": "default"})
        newer.get_value.return_value = "newer"

        def send_command(*args):
            if connection.send_command.call_count == 1:
                # The send fails, and a newer rotation starts before the retry
                pool.re_auth_callback(newer)
                raise redis.ConnectionError("connection lost")
            # The retry reconnects, and the handshake clears the pending token
            connection.set_re_auth_token(None)

        connection.send_command.side_effect = send_command

        pool.re_auth_callback(older)

        assert connection.send_command.call_args_list == [
            mock.call("AUTH", "default", "older"),
            mock.call("AUTH", "default", "older"),
        ]
        assert connection.set_re_auth_token.call_args_list[-1] == mock.call(newer)
        assert pool._available_connections == [connection]

    @pytest.mark.fixed_client
    @pytest.mark.parametrize("cause", ["marked", "retired"])
    def test_re_auth_closes_a_connection_marked_or_retired_meanwhile(self, cause):
        """
        While its AUTH is out, the connection counts as in use: a maintenance
        handler marks it for reconnect, or the pool is retired. It is closed
        when it goes back, as a release closes it.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        connection = mock.Mock(
            spec=Connection,
            pid=os.getpid(),
            retry=Retry(NoBackoff(), 0),
            _needs_auth=False,
            **{"should_reconnect.return_value": False},
        )
        pool._available_connections.append(connection)

        def read_auth_response():
            if cause == "marked":
                connection.should_reconnect.return_value = True
            else:
                pool._retired = True
            return b"OK"

        connection.read_response.side_effect = read_auth_response

        pool.re_auth_callback(mock.Mock())

        connection.disconnect.assert_called_once_with()
        assert pool._available_connections == [connection]
        assert not pool._in_use_connections

    @pytest.mark.fixed_client
    @pytest.mark.parametrize(
        "pool_class", [redis.ConnectionPool, redis.BlockingConnectionPool]
    )
    def test_checkout_skips_re_auth_before_any_rotation(
        self, pool_class, master_connection_kwargs
    ):
        """Without a token rotation, a checkout does not pay for the re-auth step."""
        with closing(pool_class(max_connections=1, **master_connection_kwargs)) as pool:
            connection = pool.get_connection()
            pool.release(connection)

            with mock.patch.object(connection, "re_auth") as re_auth:
                assert pool.get_connection() is connection

            re_auth.assert_not_called()

    @pytest.mark.fixed_client
    @pytest.mark.parametrize(
        "pool_class", [redis.ConnectionPool, redis.BlockingConnectionPool]
    )
    def test_rotation_between_release_auth_and_return(
        self, pool_class, master_connection_kwargs
    ):
        """
        release() runs the deferred AUTH before it takes the pool lock. A
        rotation that sets the token in between leaves the connection free
        with the token pending, so the checkout has to send it.
        """
        token = mock.Mock()
        token.try_get.return_value = "default"
        token.get_value.return_value = "token"
        with closing(pool_class(max_connections=1, **master_connection_kwargs)) as pool:
            connection = pool.get_connection()
            re_auth = connection.re_auth

            def re_auth_then_rotate():
                re_auth()
                # The rotation starts once the release has found no token
                pool.re_auth_callback(token)

            with (
                mock.patch.object(connection, "send_command") as send_command,
                mock.patch.object(connection, "read_response") as read_response,
            ):
                with mock.patch.object(
                    connection, "re_auth", side_effect=re_auth_then_rotate
                ):
                    pool.release(connection)

                send_command.assert_not_called()
                assert connection._re_auth_token is token

                assert pool.get_connection() is connection
                send_command.assert_called_once_with("AUTH", "default", "token")
                read_response.assert_called_once_with()
                assert connection._re_auth_token is None

    @pytest.mark.fixed_client
    def test_checkout_keeps_a_failed_pending_token_pending(
        self, master_connection_kwargs
    ):
        pool = self.get_pool(
            connection_kwargs=master_connection_kwargs, max_connections=1
        )
        with closing(pool):
            connection = pool.get_connection()
            pool.release(connection)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            # As re_auth_callback() does before it sets any token
            pool._latest_re_auth_token = token
            connection.set_re_auth_token(token)

            with (
                mock.patch.object(connection, "send_command") as send_command,
                mock.patch.object(
                    connection,
                    "read_response",
                    side_effect=redis.ResponseError("rejected"),
                ),
            ):
                assert pool.get_connection() is connection

            send_command.assert_called_once_with("AUTH", "default", "token")
            # The socket is still authenticated with the previous credentials,
            # and the token stays pending for the next checkout to retry.
            assert connection._re_auth_token is token
            assert connection.is_connected

    @pytest.mark.fixed_client
    @pytest.mark.parametrize(
        "pool_class", [redis.ConnectionPool, redis.BlockingConnectionPool]
    )
    def test_interrupted_checkout_re_auth_disconnects_and_releases(
        self, pool_class, master_connection_kwargs
    ):
        """
        The AUTH reply was not read, so the socket must not serve the next
        command, and the connection must go back to the pool.
        """

        class Interrupt(BaseException):
            pass

        with closing(pool_class(max_connections=1, **master_connection_kwargs)) as pool:
            connection = pool.get_connection()
            pool.release(connection)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            # As re_auth_callback() does before it sets any token
            pool._latest_re_auth_token = token
            connection.set_re_auth_token(token)

            with (
                mock.patch.object(connection, "send_command"),
                mock.patch.object(connection, "read_response", side_effect=Interrupt),
            ):
                with pytest.raises(Interrupt):
                    pool.get_connection()

            assert not connection.is_connected
            # The slot is not lost. The new socket authenticates with current
            # credentials, which replaces the pending token.
            assert pool.get_connection() is connection
            assert connection.is_connected
            assert connection._re_auth_token is None

    def test_reuse_previously_released_connection(self, master_connection_kwargs):
        pool = self.get_pool(connection_kwargs=master_connection_kwargs)
        c1 = pool.get_connection()
        pool.release(c1)
        c2 = pool.get_connection()
        assert c1 == c2

    def test_release_not_owned_connection(self, master_connection_kwargs):
        pool1 = self.get_pool(connection_kwargs=master_connection_kwargs)
        c1 = pool1.get_connection()
        pool2 = self.get_pool(connection_kwargs=master_connection_kwargs)
        c2 = pool2.get_connection()
        pool2.release(c2)

        assert len(pool2._available_connections) == 1

        pool2.release(c1)
        assert len(pool2._available_connections) == 1

    @pytest.mark.fixed_client
    def test_retired_pool_disconnects_released_connection(self):
        """
        A retired pool closes every connection released to it, also one checked
        out after it was retired, and still takes the connection back.
        """
        pool = self.get_pool(connection_class=DummyConnection)
        pool._retired = True
        connection = pool.get_connection()
        assert connection._sock is not None

        pool.release(connection)

        assert connection._sock is None
        assert pool._available_connections == [connection]

    @pytest.mark.fixed_client
    def test_repr_contains_db_info_tcp(self):
        connection_kwargs = {
            "host": "localhost",
            "port": 6379,
            "db": 1,
            "client_name": "test-client",
        }
        pool = self.get_pool(
            connection_kwargs=connection_kwargs, connection_class=redis.Connection
        )
        expected = "host=localhost,port=6379,db=1,client_name=test-client"
        assert expected in repr(pool)

    @pytest.mark.fixed_client
    def test_repr_contains_db_info_unix(self):
        connection_kwargs = {"path": "/abc", "db": 1, "client_name": "test-client"}
        pool = self.get_pool(
            connection_kwargs=connection_kwargs,
            connection_class=redis.UnixDomainSocketConnection,
        )
        expected = "path=/abc,db=1,client_name=test-client"
        assert expected in repr(pool)

    def test_pool_disconnect(self, master_connection_kwargs):
        pool = self.get_pool(connection_kwargs=master_connection_kwargs)

        conn = pool.get_connection()
        pool.disconnect()
        assert not conn._sock

        conn.connect()
        pool.disconnect(inuse_connections=False)
        assert conn._sock

    def test_pool_context_manager(self):
        pool = self.get_pool(connection_class=DummyConnection)

        with pool as entered:
            assert entered is pool
            conn = pool.get_connection()
            conn.connect()
            assert conn._sock is not None

        # exiting the context closes the pool, disconnecting all connections
        assert conn._sock is None


class TestBlockingConnectionPool:
    def get_pool(self, connection_kwargs=None, max_connections=10, timeout=20):
        connection_kwargs = connection_kwargs or {}
        pool = redis.BlockingConnectionPool(
            connection_class=DummyConnection,
            max_connections=max_connections,
            timeout=timeout,
            **connection_kwargs,
        )
        return pool

    def test_connection_creation(self, master_host):
        connection_kwargs = {
            "foo": "bar",
            "biz": "baz",
            "host": master_host[0],
            "port": master_host[1],
        }

        pool = self.get_pool(connection_kwargs=connection_kwargs)
        connection = pool.get_connection()
        assert isinstance(connection, DummyConnection)
        assert_kwargs_subset(connection.kwargs, connection_kwargs)

    def test_multiple_connections(self, master_host):
        connection_kwargs = {"host": master_host[0], "port": master_host[1]}
        pool = self.get_pool(connection_kwargs=connection_kwargs)
        c1 = pool.get_connection()
        c2 = pool.get_connection()
        assert c1 != c2

    @pytest.mark.fixed_client
    @pytest.mark.parametrize("credentials, auth_args", RE_AUTH_CREDENTIALS)
    def test_re_auth_sends_what_the_credential_provider_passed(
        self, credentials, auth_args
    ):
        pool = self.get_pool(max_connections=2)
        free = mock.Mock(
            spec=Connection, retry=Retry(NoBackoff(), 0), _needs_auth=False
        )
        in_use = mock.Mock(spec=Connection)
        pool._connections.extend([free, in_use])
        # One of the two slots holds the free connection, the other is the
        # in-use one's
        pool.pool.get_nowait()
        pool.pool.get_nowait()
        pool.pool.put_nowait(free)

        pool.re_auth_callback(credentials)

        free.send_command.assert_called_once_with("AUTH", *auth_args)
        in_use.set_re_auth_token.assert_called_once_with(credentials)
        assert pool.pool.get_nowait() is free

    @pytest.mark.fixed_client
    def test_checkout_during_idle_re_auth(self):
        pool = self.get_pool(max_connections=1, timeout=0.05)
        connection = pool.get_connection()
        pool.release(connection)
        token = mock.Mock()
        token.try_get.return_value = "default"
        token.get_value.return_value = "token"
        auth_started = Event()
        finish_auth = Event()
        errors = []

        def read_auth_response():
            auth_started.set()
            assert finish_auth.wait(timeout=5)
            return b"OK"

        def refresh():
            try:
                pool.re_auth_callback(token)
            except BaseException as error:
                errors.append(error)

        connection.retry = Retry(NoBackoff(), 0)
        connection.send_command = mock.Mock()
        connection.read_response = mock.Mock(side_effect=read_auth_response)

        refresher = Thread(target=refresh)
        refresher.start()
        try:
            assert auth_started.wait(timeout=5)
            # The connection stays out of the queue until its AUTH reply is read.
            with pytest.raises(redis.ConnectionError, match="No connection available"):
                pool.get_connection()
        finally:
            finish_auth.set()
            refresher.join(timeout=5)

        assert not errors
        connection.send_command.assert_called_once_with("AUTH", "default", "token")
        assert pool.get_connection() is connection

    @staticmethod
    def _idle_connection_with_held_re_auth_reply(pool, read_started, finish_read):
        """The pool's idle connection, its AUTH reply held until finish_read is set."""
        connection = pool.get_connection()
        pool.release(connection)

        def read_auth_response():
            read_started.set()
            assert finish_read.wait(timeout=5)
            return b"OK"

        connection.retry = Retry(NoBackoff(), 0)
        connection.send_command = mock.Mock()
        connection.read_response = mock.Mock(side_effect=read_auth_response)
        return connection

    @pytest.mark.fixed_client
    def test_checkout_below_the_limit_waits_for_a_connection_out_for_its_re_auth_reply(
        self,
    ):
        """
        Below max_connections the queue holds empty slots, so the checkout
        could open a connection, which the pool would keep. It waits instead,
        and gets the connection back once its AUTH reply is read.
        """
        pool = self.get_pool(max_connections=10)
        read_started = Event()
        finish_read = Event()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )
        checkouts = []

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        checker = Thread(target=lambda: checkouts.append(pool.get_connection()))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            checker.start()
            checker.join(timeout=0.1)
            # Waiting for the AUTH reply, with no connection opened
            assert checker.is_alive()
            assert pool._connections == [connection]
        finally:
            finish_read.set()
            refresher.join(timeout=5)
            if checker.ident is not None:
                checker.join(timeout=5)

        assert checkouts == [connection]
        assert pool._connections == [connection]
        assert not pool._connections_out_for_re_auth

    @pytest.mark.fixed_client
    def test_release_wakes_a_checkout_waiting_for_re_auth(self):
        pool = self.get_pool(max_connections=10)
        read_started = Event()
        finish_read = Event()
        in_use = pool.get_connection()
        self._idle_connection_with_held_re_auth_reply(pool, read_started, finish_read)
        checkouts = []

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        checker = Thread(target=lambda: checkouts.append(pool.get_connection()))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            checker.start()
            checker.join(timeout=0.1)
            assert checker.is_alive()
            # The released connection serves the checkout before the AUTH
            # reply arrives
            pool.release(in_use)
            checker.join(timeout=5)
            assert checkouts == [in_use]
        finally:
            finish_read.set()
            refresher.join(timeout=5)
            if checker.ident is not None:
                checker.join(timeout=5)

        assert len(pool._connections) == 2

    @pytest.mark.fixed_client
    def test_checkout_waits_for_re_auth_at_most_socket_timeout(self):
        pool = self.get_pool(
            connection_kwargs={"socket_timeout": 0.05}, max_connections=10
        )
        read_started = Event()
        finish_read = Event()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            started = time.monotonic()
            # Then it takes an empty slot, as if none were out
            checked_out = pool.get_connection()
            elapsed = time.monotonic() - started
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        assert checked_out is not connection
        assert isinstance(checked_out, DummyConnection)
        assert 0.04 <= elapsed < 1
        assert len(pool._connections) == 2

    @pytest.mark.fixed_client
    def test_checkout_waits_for_a_held_pool_lock_no_longer_than_for_re_auth(self):
        """
        A pool with a client-side cache holds the pool lock for the AUTH round
        trip. The checkout does not wait for that lock any longer than it
        waits for the connection.
        """
        pool = self.get_pool(
            connection_kwargs={"socket_timeout": 0.05}, max_connections=10
        )
        read_started = Event()
        finish_read = Event()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )

        def refresh():
            with pool._lock:
                pool.re_auth_callback(mock.Mock())

        refresher = Thread(target=refresh)
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            started = time.monotonic()
            checked_out = pool.get_connection()
            elapsed = time.monotonic() - started
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        assert checked_out is not connection
        assert isinstance(checked_out, DummyConnection)
        assert 0.04 <= elapsed < 1
        assert len(pool._connections) == 2

    @pytest.mark.fixed_client
    def test_wait_for_re_auth_counts_against_the_checkout_timeout(self):
        """
        Below max_connections, a checkout whose timeout is shorter than the
        wait for the AUTH reply spends all of it there. It then takes an empty
        slot at once, as if none were out, instead of raising.
        """
        pool = self.get_pool(max_connections=10, timeout=0.05)
        read_started = Event()
        finish_read = Event()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            with mock.patch.object(pool.pool, "get", wraps=pool.pool.get) as get:
                started = time.monotonic()
                checked_out = pool.get_connection()
                elapsed = time.monotonic() - started
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        get.assert_called_once_with(block=True, timeout=0.0)
        assert checked_out is not connection
        assert isinstance(checked_out, DummyConnection)
        assert 0.04 <= elapsed < 1

    @pytest.mark.fixed_client
    def test_checkout_at_the_limit_waits_in_the_queue_for_a_connection_out_for_re_auth(
        self,
    ):
        """
        With every connection out, the queue holds no empty slot, so the
        checkout waits in the queue itself, with its whole timeout, and gets
        the connection once its AUTH reply is read.
        """
        pool = self.get_pool(max_connections=1, timeout=5)
        read_started = Event()
        finish_read = Event()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )
        checkouts = []

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            with mock.patch.object(pool.pool, "get", wraps=pool.pool.get) as get:
                checker = Thread(target=lambda: checkouts.append(pool.get_connection()))
                checker.start()
                checker.join(timeout=0.1)
                assert checker.is_alive()
                finish_read.set()
                checker.join(timeout=5)
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        get.assert_called_once_with(block=True, timeout=5)
        assert checkouts == [connection]

    @pytest.mark.fixed_client
    def test_checkout_takes_a_free_connection_without_waiting_for_re_auth(self):
        """
        A free connection on top of the queue is the one the checkout gets, so
        it does not wait for the connection out for AUTH, or for the pool lock
        that a pool with a client-side cache holds for the round trip.
        """
        pool = self.get_pool(
            connection_kwargs={"socket_timeout": 0.5}, max_connections=10
        )
        read_started = Event()
        finish_read = Event()
        disconnected = pool.get_connection()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )
        # Released last, so it is on top; the rotation sends it no AUTH and
        # puts it back on top
        disconnected.disconnect()
        pool.release(disconnected)

        def refresh():
            with pool._lock:
                pool.re_auth_callback(mock.Mock())

        refresher = Thread(target=refresh)
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            assert pool._connections_out_for_re_auth == {connection}
            started = time.monotonic()
            checked_out = pool.get_connection()
            elapsed = time.monotonic() - started
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        assert checked_out is disconnected
        assert elapsed < 0.25
        assert len(pool._connections) == 2

    @pytest.mark.fixed_client
    def test_checkout_from_a_fifo_queue_does_not_wait_for_re_auth(self):
        """
        A first in, first out queue hands out its empty slots first, so the
        connection out for AUTH would not be the one the checkout gets, and
        it does not wait for it.
        """
        pool = redis.BlockingConnectionPool(
            connection_class=DummyConnection,
            max_connections=10,
            queue_class=queue.Queue,
            socket_timeout=0.5,
        )
        read_started = Event()
        finish_read = Event()
        connection = self._idle_connection_with_held_re_auth_reply(
            pool, read_started, finish_read
        )

        refresher = Thread(target=pool.re_auth_callback, args=(mock.Mock(),))
        refresher.start()
        try:
            assert read_started.wait(timeout=5)
            assert pool._connections_out_for_re_auth == {connection}
            started = time.monotonic()
            checked_out = pool.get_connection()
            elapsed = time.monotonic() - started
        finally:
            finish_read.set()
            refresher.join(timeout=5)

        assert checked_out is not connection
        assert isinstance(checked_out, DummyConnection)
        assert elapsed < 0.25
        assert len(pool._connections) == 2

    @pytest.mark.fixed_client
    @pytest.mark.parametrize(
        "in_maintenance", [False, True], ids=["normal", "in-maintenance"]
    )
    def test_return_after_re_auth_closes_a_marked_connection_as_release_does(
        self, in_maintenance
    ):
        """
        A connection marked for reconnect while its AUTH reply is read is
        closed without the pool lock, but under it in maintenance, as
        ``release`` closes one, and then goes back to the queue.
        """
        pool = self.get_pool(max_connections=10)
        connection = pool.get_connection()
        pool.release(connection)
        connection.should_reconnect = mock.Mock(return_value=False)
        lock_free_on_close = []
        disconnect = connection.disconnect

        def lock_is_free():
            # Asked from another thread: the pool lock is reentrant
            free = []

            def try_lock():
                acquired = pool._lock.acquire(blocking=False)
                free.append(acquired)
                if acquired:
                    pool._lock.release()

            checker = Thread(target=try_lock)
            checker.start()
            checker.join(timeout=5)
            return free == [True]

        def read_auth_response():
            # Marked by a notification read along with the AUTH reply
            connection.should_reconnect.return_value = True
            return b"OK"

        def close():
            lock_free_on_close.append(lock_is_free())
            disconnect()

        connection.retry = Retry(NoBackoff(), 0)
        connection.send_command = mock.Mock()
        connection.read_response = mock.Mock(side_effect=read_auth_response)
        connection.disconnect = mock.Mock(side_effect=close)

        pool.set_in_maintenance(in_maintenance)
        try:
            pool.re_auth_callback(mock.Mock())
        finally:
            pool.set_in_maintenance(False)

        assert lock_free_on_close == [not in_maintenance]
        assert not connection.is_connected
        assert not pool._connections_out_for_re_auth
        assert pool.pool.queue[-1] is connection

    @pytest.mark.fixed_client
    def test_a_newer_rotation_keeps_its_entry_for_a_connection_returned_meanwhile(
        self,
    ):
        """
        A newer rotation that drains the queue right after an older one put a
        connection back must not lose that connection's entry when the older
        rotation clears its own, or a checkout during the newer AUTH round
        trip would open a connection.
        """
        pool = self.get_pool(max_connections=10)
        connection = pool.get_connection()
        pool.release(connection)
        newer_read = Event()
        finish_newer_read = Event()
        reads = []

        def read_auth_response():
            reads.append(None)
            if len(reads) == 2:
                newer_read.set()
                assert finish_newer_read.wait(timeout=5)
            return b"OK"

        connection.retry = Retry(NoBackoff(), 0)
        connection.send_command = mock.Mock()
        connection.read_response = mock.Mock(side_effect=read_auth_response)
        put_nowait = pool.pool.put_nowait
        newer = []

        def put_back(item):
            put_nowait(item)
            if item is connection and not newer:
                # A newer rotation starts right after the older one put the
                # connection back
                newer.append(Thread(target=pool.re_auth_callback, args=(mock.Mock(),)))
                newer[0].start()
                newer[0].join(timeout=0.1)

        with mock.patch.object(pool.pool, "put_nowait", side_effect=put_back):
            pool.re_auth_callback(mock.Mock())
            try:
                assert newer_read.wait(timeout=5)
                # Out for the newer rotation's AUTH reply
                assert pool._connections_out_for_re_auth == {connection}
            finally:
                finish_newer_read.set()
                newer[0].join(timeout=5)

        assert not pool._connections_out_for_re_auth
        assert pool.get_connection() is connection

    @pytest.mark.fixed_client
    def test_release_applies_rotated_token(self, master_connection_kwargs):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"

            with (
                mock.patch.object(connection, "send_command") as send_command,
                mock.patch.object(connection, "read_response") as read_response,
            ):
                pool.re_auth_callback(token)
                send_command.assert_not_called()

                pool.release(connection)

            send_command.assert_called_once_with("AUTH", "default", "token")
            read_response.assert_called_once_with()
            assert pool.get_connection() is connection

    @pytest.mark.fixed_client
    def test_release_during_idle_re_auth(self, master_connection_kwargs):
        with redis.BlockingConnectionPool(
            max_connections=2, **master_connection_kwargs
        ) as pool:
            idle = pool.get_connection()
            in_use = pool.get_connection()
            pool.release(idle)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            auth_started = Event()
            finish_auth = Event()
            errors = []

            def read_auth_response():
                auth_started.set()
                assert finish_auth.wait(timeout=5)
                return b"OK"

            def refresh():
                try:
                    pool.re_auth_callback(token)
                except BaseException as error:
                    errors.append(error)

            with (
                mock.patch.object(idle, "send_command"),
                mock.patch.object(
                    idle, "read_response", side_effect=read_auth_response
                ),
                mock.patch.object(in_use, "send_command") as send_command,
                mock.patch.object(in_use, "read_response") as read_response,
            ):
                refresher = Thread(target=refresh)
                refresher.start()
                try:
                    assert auth_started.wait(timeout=5)
                    # re_auth_callback() sets the token on the in-use
                    # connections before the idle AUTH round trip, so the
                    # release sends it, without waiting for that round trip.
                    pool.release(in_use)
                    send_command.assert_called_once_with("AUTH", "default", "token")
                    read_response.assert_called_once_with()
                finally:
                    finish_auth.set()
                    refresher.join(timeout=5)

                assert not errors
                assert in_use._re_auth_token is None
                assert pool.get_connection() is idle
                assert pool.get_connection() is in_use
                # Nothing is pending, so the checkout sends no AUTH again.
                send_command.assert_called_once()

    @pytest.mark.fixed_client
    def test_release_keeps_the_slot_when_re_auth_fails(self):
        pool = self.get_pool(max_connections=1, timeout=0.05)
        connection = pool.get_connection()
        connection.re_auth = mock.Mock(
            side_effect=[redis.ConnectionError("broken"), None]
        )
        # As re_auth_callback() does before it sets any token
        pool._latest_re_auth_token = mock.Mock()

        pool.release(connection)

        # The listener logs the failure and leaves the token pending, so the
        # slot is not lost and the next checkout retries the AUTH.
        assert pool.get_connection() is connection
        assert connection.re_auth.call_count == 2

    @pytest.mark.fixed_client
    def test_checkout_does_not_fail_on_a_rejected_pending_token(
        self, master_connection_kwargs
    ):
        """A rotation the server rejects must not fail every checkout."""
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            r = redis.Redis(connection_pool=pool)
            assert r.ping() is True
            connection = pool.get_connection()
            pool.release(connection)
            # Idle with a token pending, as a rotation leaves it. The server
            # rejects it, because that user doesn't exist.
            token = mock.Mock()
            token.try_get.return_value = "re-auth-test-no-such-user"
            token.get_value.return_value = "token"
            # As re_auth_callback() does before it sets any token
            pool._latest_re_auth_token = token
            connection.set_re_auth_token(token)

            # The checkout logs the failure and hands the connection out.
            with mock.patch.object(
                connection, "send_command", wraps=connection.send_command
            ) as send_command:
                assert r.ping() is True
                assert r.ping() is True

            # Sent by the checkout, before the command
            assert send_command.call_args_list[0] == mock.call(
                "AUTH", "re-auth-test-no-such-user", "token"
            )

    @pytest.mark.fixed_client
    def test_checkout_keeps_a_failed_pending_token_pending(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            pool.release(connection)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            # As re_auth_callback() does before it sets any token
            pool._latest_re_auth_token = token
            connection.set_re_auth_token(token)

            with (
                mock.patch.object(connection, "send_command") as send_command,
                mock.patch.object(
                    connection,
                    "read_response",
                    side_effect=redis.ResponseError("rejected"),
                ),
            ):
                assert pool.get_connection() is connection

            send_command.assert_called_once_with("AUTH", "default", "token")
            # The socket is still authenticated with the previous credentials,
            # and the token stays pending for the next checkout to retry.
            assert connection._re_auth_token is token
            assert connection.is_connected

    @pytest.mark.fixed_client
    def test_listener_error_still_returns_the_connection(self):
        pool = self.get_pool(max_connections=1, timeout=0.05)
        connection = pool.get_connection()

        with mock.patch.object(
            pool._event_dispatcher, "dispatch", side_effect=RuntimeError("listener")
        ):
            with pytest.raises(RuntimeError, match="listener"):
                pool.release(connection)

        assert pool._get_free_connections() == {connection}
        assert pool.get_connection() is connection

    @pytest.mark.fixed_client
    @pytest.mark.onlynoncluster
    def test_pipeline_reset_releases_once_when_the_release_raises(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=2, timeout=0.05, **master_connection_kwargs
        ) as pool:
            r = redis.Redis(connection_pool=pool)
            # Keep the other connection out so the queue has room for a duplicate.
            pool.get_connection()

            with r.pipeline() as pipe:
                pipe.watch("key")
                connection = pipe.connection
                with mock.patch.object(
                    pool._event_dispatcher,
                    "dispatch",
                    side_effect=RuntimeError("listener"),
                ):
                    with pytest.raises(RuntimeError, match="listener"):
                        pipe.reset()
                # __exit__() resets the pipeline again, and must not release
                # the same connection a second time.

            assert list(pool.pool.queue).count(connection) == 1

    @pytest.mark.fixed_client
    @pytest.mark.onlynoncluster
    def test_failed_re_auth_on_release_does_not_queue_twice(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=2, timeout=0.05, **master_connection_kwargs
        ) as pool:
            r = redis.Redis(connection_pool=pool)
            # Keep the other connection out so the queue has room for a duplicate.
            pool.get_connection()
            token = mock.Mock()
            # The server rejects AUTH for a user that doesn't exist.
            token.try_get.return_value = "re-auth-test-no-such-user"
            token.get_value.return_value = "token"

            with r.pipeline() as pipe:
                pipe.watch("key")
                connection = pipe.connection
                pool.re_auth_callback(token)
                # Release runs the deferred AUTH, which fails. __exit__()
                # then resets the pipeline again.
                pipe.reset()

            assert list(pool.pool.queue).count(connection) == 1

    @pytest.mark.fixed_client
    def test_idle_re_auth_clears_an_older_pending_token(self, master_connection_kwargs):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            pool.release(connection)
            # Idle with a token pending, as a release during an earlier
            # rotation leaves it. That token has since expired.
            expired = mock.Mock()
            expired.try_get.return_value = "re-auth-test-no-such-user"
            expired.get_value.return_value = "expired"
            connection.set_re_auth_token(expired)
            # The AUTH reaches the server, so it needs credentials the
            # server accepts.
            username = master_connection_kwargs.get("username", "default")
            password = master_connection_kwargs.get("password", "token")
            token = mock.Mock()
            token.try_get.return_value = username
            token.get_value.return_value = password

            with mock.patch.object(
                connection, "send_command", wraps=connection.send_command
            ) as send_command:
                pool.re_auth_callback(token)
                assert pool.get_connection() is connection

            send_command.assert_called_once_with("AUTH", username, password)

    @pytest.mark.fixed_client
    def test_re_auth_continues_past_a_rejected_free_connection(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=3, **master_connection_kwargs
        ) as pool:
            rejected = pool.get_connection()
            accepted = pool.get_connection()
            in_use = pool.get_connection()
            pool.release(rejected)
            pool.release(accepted)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"

            with (
                mock.patch.object(rejected, "send_command"),
                mock.patch.object(
                    rejected,
                    "read_response",
                    side_effect=redis.AuthenticationError("rejected"),
                ),
                mock.patch.object(accepted, "send_command") as send_command,
                mock.patch.object(accepted, "read_response"),
            ):
                with pytest.raises(redis.AuthenticationError, match="rejected"):
                    pool.re_auth_callback(token)

            # The rejected connection keeps the token pending, like an in-use
            # one, and both go back in the queue.
            send_command.assert_called_once_with("AUTH", "default", "token")
            assert rejected._re_auth_token is token
            assert accepted._re_auth_token is None
            assert in_use._re_auth_token is token
            assert pool._get_free_connections() == {rejected, accepted}

    @pytest.mark.fixed_client
    def test_interrupted_re_auth_disconnects_the_unread_connections(
        self, master_connection_kwargs
    ):
        class Interrupt(BaseException):
            pass

        with redis.BlockingConnectionPool(
            max_connections=2, **master_connection_kwargs
        ) as pool:
            first = pool.get_connection()
            second = pool.get_connection()
            pool.release(first)
            pool.release(second)

            with (
                mock.patch.object(first, "send_command"),
                mock.patch.object(first, "read_response", side_effect=Interrupt()),
                mock.patch.object(second, "send_command"),
                mock.patch.object(second, "read_response") as read_response,
            ):
                # Read least recently used first, so each goes back to the
                # LIFO queue in its old order: first is read first.
                with pytest.raises(Interrupt):
                    pool.re_auth_callback(mock.Mock())

            # Their AUTH replies would be read by the next command on them.
            read_response.assert_not_called()
            assert not first.is_connected
            assert not second.is_connected
            assert pool._get_free_connections() == {first, second}

    @pytest.mark.fixed_client
    def test_re_auth_keeps_the_queue_lifo(self, master_connection_kwargs):
        with redis.BlockingConnectionPool(
            max_connections=2, **master_connection_kwargs
        ) as pool:
            first = pool.get_connection()
            second = pool.get_connection()
            pool.release(first)
            pool.release(second)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"

            with (
                mock.patch.object(first, "send_command"),
                mock.patch.object(first, "read_response"),
                mock.patch.object(second, "send_command"),
                mock.patch.object(second, "read_response"),
            ):
                pool.re_auth_callback(token)

            # second was released last, so it is still handed out first.
            assert pool.get_connection() is second

    @pytest.mark.fixed_client
    def test_blocked_checkout_gets_a_connection_once_its_reply_is_read(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=2, timeout=5, **master_connection_kwargs
        ) as pool:
            first = pool.get_connection()
            second = pool.get_connection()
            pool.release(first)
            pool.release(second)
            second_read = Event()
            second_reply = Event()
            errors = []

            def read_second_reply():
                second_read.set()
                assert second_reply.wait(timeout=5)
                return b"OK"

            def refresh():
                try:
                    pool.re_auth_callback(token)
                except BaseException as error:
                    errors.append(error)

            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"

            with (
                mock.patch.object(first, "send_command"),
                mock.patch.object(first, "read_response"),
                mock.patch.object(second, "send_command"),
                mock.patch.object(
                    second, "read_response", side_effect=read_second_reply
                ),
            ):
                refresher = Thread(target=refresh)
                refresher.start()
                try:
                    assert second_read.wait(timeout=5)
                    # The least recently used one is read first, so second's
                    # reply is pending once first is back in the queue.
                    assert _lock_is_free(pool._lock)
                    assert pool.get_connection() is first
                finally:
                    second_reply.set()
                    refresher.join(timeout=5)

            assert not errors
            assert pool._get_free_connections() == {second}

    @pytest.mark.fixed_client
    def test_an_older_re_auth_does_not_undo_a_newer_one(self, master_connection_kwargs):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            pool.release(connection)
            first_read = Event()
            first_reply = Event()
            errors = []

            def read_auth_response():
                first_read.set()
                assert first_reply.wait(timeout=5)
                return b"OK"

            def rotate(token):
                try:
                    pool.re_auth_callback(token)
                except BaseException as error:
                    errors.append(error)

            older = mock.Mock(**{"try_get.return_value": "default"})
            older.get_value.return_value = "older"
            newer = mock.Mock(**{"try_get.return_value": "default"})
            newer.get_value.return_value = "newer"

            with (
                mock.patch.object(connection, "send_command") as send_command,
                mock.patch.object(
                    connection, "read_response", side_effect=read_auth_response
                ),
            ):
                first = Thread(target=rotate, args=(older,))
                first.start()
                try:
                    assert first_read.wait(timeout=5)
                    # Out of the queue for the older AUTH, so the newer token
                    # is deferred to it
                    pool.re_auth_callback(newer)
                finally:
                    first_reply.set()
                    first.join(timeout=5)

            assert not errors
            send_command.assert_called_once_with("AUTH", "default", "older")
            assert connection._re_auth_token is newer
            assert pool._get_free_connections() == {connection}

    @pytest.mark.fixed_client
    def test_re_auth_holds_the_pool_lock_when_the_pool_caches(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            pool.release(connection)
            pool.cache = mock.Mock()
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            lock_free = []

            def read_auth_response():
                lock_free.append(_lock_is_free(pool._lock))
                return b"OK"

            try:
                with (
                    mock.patch.object(connection, "send_command"),
                    mock.patch.object(
                        connection, "read_response", side_effect=read_auth_response
                    ),
                ):
                    pool.re_auth_callback(token)
            finally:
                pool.cache = None

            # A cache hit drains the entry's connection under the pool lock,
            # so with a cache the AUTH reply is read under it too
            assert lock_free == [False]
            assert pool._get_free_connections() == {connection}

    @pytest.mark.fixed_client
    @pytest.mark.parametrize("cause", ["marked", "retired"])
    def test_re_auth_closes_a_connection_marked_or_retired_meanwhile(
        self, cause, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            pool.release(connection)
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"

            def read_auth_response():
                # Out of the queue for its AUTH, so a maintenance handler
                # counts it as in use
                if cause == "marked":
                    connection.mark_for_reconnect()
                else:
                    pool._retired = True
                return b"OK"

            with (
                mock.patch.object(connection, "send_command"),
                mock.patch.object(
                    connection, "read_response", side_effect=read_auth_response
                ),
            ):
                pool.re_auth_callback(token)

            assert not connection.is_connected
            assert not connection.should_reconnect()
            assert pool._get_free_connections() == {connection}

    @pytest.mark.fixed_client
    def test_release_runs_the_auth_before_the_connection_is_queued(
        self, master_connection_kwargs
    ):
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            observed = []

            def read_response():
                observed.append(
                    (
                        connection in pool._get_free_connections(),
                        _lock_is_free(pool._lock),
                    )
                )
                return b"OK"

            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            connection.set_re_auth_token(token)

            with (
                mock.patch.object(connection, "send_command"),
                mock.patch.object(
                    connection, "read_response", side_effect=read_response
                ),
            ):
                pool.release(connection)

            assert observed == [(False, True)]
            assert pool._get_free_connections() == {connection}

    @pytest.mark.fixed_client
    def test_release_skips_the_auth_for_a_connection_it_no_longer_owns(
        self, master_connection_kwargs
    ):
        """It is disconnected instead of returned, so the AUTH is pointless."""
        with redis.BlockingConnectionPool(
            max_connections=1, **master_connection_kwargs
        ) as pool:
            connection = pool.get_connection()
            token = mock.Mock()
            token.try_get.return_value = "default"
            token.get_value.return_value = "token"
            connection.set_re_auth_token(token)

            with (
                mock.patch.object(connection, "send_command") as send_command,
                mock.patch.object(pool, "owns_connection", return_value=False),
            ):
                pool.release(connection)

            send_command.assert_not_called()
            assert connection._re_auth_token is token
            assert not connection.is_connected

    @pytest.mark.fixed_client
    def test_set_retry_updates_pooled_connections(self):
        pool = self.get_pool()
        free = pool.get_connection()
        in_use = pool.get_connection()
        pool.release(free)
        retry = Retry(NoBackoff(), 5)

        pool.set_retry(retry)

        assert pool.connection_kwargs["retry"] is retry
        assert free.retry is retry
        assert in_use.retry is retry

    def test_capacity_survives_failed_connection_creation(self):
        pool = redis.BlockingConnectionPool(
            connection_class=failing_connection_class(2),
            max_connections=2,
            timeout=0.1,
        )
        for _ in range(2):
            with pytest.raises(ConstructionFailure):
                pool.get_connection()

        c1 = pool.get_connection()
        c2 = pool.get_connection()
        assert c1 != c2
        with pytest.raises(redis.ConnectionError):
            pool.get_connection()

    def test_lock_released_after_checkout_in_maintenance(self):
        pool = self.get_pool()
        pool.set_in_maintenance(True)
        # get_connection() and the nested make_connection() both take the
        # lock; they used to share one flag deciding whether to release it.
        pool.release(pool.get_connection())

        acquired = []
        t = Thread(target=lambda: acquired.append(pool._lock.acquire(timeout=1)))
        t.start()
        t.join()
        assert acquired == [True]

    def test_connection_pool_blocks_until_timeout(self, master_host):
        "When out of connections, block for timeout seconds, then raise"
        connection_kwargs = {"host": master_host[0], "port": master_host[1]}
        pool = self.get_pool(
            max_connections=1, timeout=0.1, connection_kwargs=connection_kwargs
        )
        pool.get_connection()

        start = time.monotonic()
        with mock.patch("redis.connection.record_connection_timeout") as record:
            with pytest.raises(redis.ConnectionError):
                pool.get_connection()
        # we should have waited at least 0.1 seconds
        assert time.monotonic() - start >= 0.1
        record.assert_called_once()

    def test_connection_pool_blocks_until_conn_available(self, master_host):
        """
        When out of connections, block until another connection is released
        to the pool
        """
        connection_kwargs = {"host": master_host[0], "port": master_host[1]}
        pool = self.get_pool(
            max_connections=1, timeout=2, connection_kwargs=connection_kwargs
        )
        c1 = pool.get_connection()

        def target():
            time.sleep(0.1)
            pool.release(c1)

        start = time.monotonic()
        Thread(target=target).start()
        pool.get_connection()
        elapsed = time.monotonic() - start
        # block until the release and wake on it, well before the 2 s pool timeout
        assert 0.1 <= elapsed < 1.0

    def test_reuse_previously_released_connection(self, master_host):
        connection_kwargs = {"host": master_host[0], "port": master_host[1]}
        pool = self.get_pool(connection_kwargs=connection_kwargs)
        c1 = pool.get_connection()
        pool.release(c1)
        c2 = pool.get_connection()
        assert c1 == c2

    @pytest.mark.fixed_client
    def test_retired_pool_disconnects_released_connection(self):
        """
        A retired pool closes every connection released to it, also one checked
        out after it was retired, and still takes the connection back.
        """
        pool = redis.BlockingConnectionPool(
            connection_class=DummyConnection, max_connections=1
        )
        pool._retired = True
        connection = pool.get_connection()
        assert connection._sock is not None

        pool.release(connection)

        assert connection._sock is None
        assert pool.get_connection() is connection

    @pytest.mark.fixed_client
    def test_repr_contains_db_info_tcp(self):
        pool = redis.ConnectionPool(
            host="localhost", port=6379, client_name="test-client"
        )
        expected = "host=localhost,port=6379,client_name=test-client"
        assert expected in repr(pool)

    @pytest.mark.fixed_client
    def test_repr_contains_db_info_unix(self):
        pool = redis.ConnectionPool(
            connection_class=redis.UnixDomainSocketConnection,
            path="abc",
            db=0,
            client_name="test-client",
        )
        expected = "path=abc,db=0,client_name=test-client"
        assert expected in repr(pool)

    @pytest.mark.fixed_client
    def test_repr_redacts_sensitive_information(self):
        """Test that __repr__ redacts sensitive values like password and username."""
        pool = redis.ConnectionPool(
            host="localhost",
            port=6379,
            password="secret_password_123",
            username="myuser",
            ssl_password="ssl_secret_456",
            db=0,
        )
        repr_output = repr(pool)

        # Verify sensitive values are redacted
        assert "secret_password_123" not in repr_output
        assert "myuser" not in repr_output
        assert "ssl_secret_456" not in repr_output

        # Verify the REDACTED placeholder is present
        assert "<REDACTED>" in repr_output

        # Verify non-sensitive values are still visible
        assert "host=localhost" in repr_output
        assert "port=6379" in repr_output
        assert "db=0" in repr_output

    @pytest.mark.onlynoncluster
    @skip_if_resp_version(2)
    @skip_if_server_version_lt("7.4.0")
    def test_initialise_pool_with_cache(self, master_connection_kwargs):
        pool = redis.BlockingConnectionPool(
            connection_class=Connection,
            **master_connection_kwargs,
            protocol=3,
            cache_config=CacheConfig(),
        )
        assert isinstance(pool.get_connection(), CacheProxyConnection)

    def test_pool_disconnect(self, master_host):
        connection_kwargs = {
            "foo": "bar",
            "biz": "baz",
            "host": master_host[0],
            "port": master_host[1],
        }
        pool = self.get_pool(connection_kwargs=connection_kwargs)

        conn = pool.get_connection()
        pool.disconnect()
        assert not conn._sock

        conn.connect()
        pool.disconnect(inuse_connections=False)
        assert conn._sock

    def test_pool_context_manager(self):
        pool = self.get_pool()

        with pool as entered:
            assert entered is pool
            conn = pool.get_connection()
            conn.connect()
            assert conn._sock is not None

        # exiting the context closes the pool, disconnecting all connections
        assert conn._sock is None


@pytest.mark.fixed_client
class TestConnectionPoolURLParsing:
    def test_hostname(self):
        pool = redis.ConnectionPool.from_url("redis://my.host")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "my.host"})

    def test_quoted_hostname(self):
        pool = redis.ConnectionPool.from_url("redis://my %2F host %2B%3D+")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "my / host +=+"})

    def test_port(self):
        pool = redis.ConnectionPool.from_url("redis://localhost:6380")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs, {"host": "localhost", "port": 6380}
        )

    @skip_if_server_version_lt("6.0.0")
    def test_username(self):
        pool = redis.ConnectionPool.from_url("redis://myuser:@localhost")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs, {"host": "localhost", "username": "myuser"}
        )

    @skip_if_server_version_lt("6.0.0")
    def test_quoted_username(self):
        pool = redis.ConnectionPool.from_url(
            "redis://%2Fmyuser%2F%2B name%3D%24+:@localhost"
        )
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "host": "localhost",
                "username": "/myuser/+ name=$+",
            },
        )

    def test_password(self):
        pool = redis.ConnectionPool.from_url("redis://:mypassword@localhost")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs, {"host": "localhost", "password": "mypassword"}
        )

    def test_quoted_password(self):
        pool = redis.ConnectionPool.from_url(
            "redis://:%2Fmypass%2F%2B word%3D%24+@localhost"
        )
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "host": "localhost",
                "password": "/mypass/+ word=$+",
            },
        )

    @skip_if_server_version_lt("6.0.0")
    def test_username_and_password(self):
        pool = redis.ConnectionPool.from_url("redis://myuser:mypass@localhost")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "host": "localhost",
                "username": "myuser",
                "password": "mypass",
            },
        )

    def test_db_as_argument(self):
        pool = redis.ConnectionPool.from_url("redis://localhost", db=1)
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "localhost", "db": 1})

    def test_db_in_path(self):
        pool = redis.ConnectionPool.from_url("redis://localhost/2", db=1)
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "localhost", "db": 2})

    def test_db_in_querystring(self):
        pool = redis.ConnectionPool.from_url("redis://localhost/2?db=3", db=1)
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "localhost", "db": 3})

    def test_extra_typed_querystring_options(self):
        pool = redis.ConnectionPool.from_url(
            "redis://localhost/2?socket_timeout=20&socket_connect_timeout=10"
            "&socket_keepalive=&retry_on_timeout=Yes&max_connections=10"
        )

        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "host": "localhost",
                "db": 2,
                "socket_timeout": 20.0,
                "socket_connect_timeout": 10.0,
                "retry_on_timeout": True,
            },
        )
        assert pool.max_connections == 10

    def test_boolean_parsing(self):
        for expected, value in (
            (None, None),
            (None, ""),
            (False, 0),
            (False, "0"),
            (False, "f"),
            (False, "F"),
            (False, "False"),
            (False, "n"),
            (False, "N"),
            (False, "No"),
            (False, "off"),
            (False, "OFF"),
            (False, "Off"),
            (True, 1),
            (True, "1"),
            (True, "y"),
            (True, "Y"),
            (True, "Yes"),
        ):
            assert expected is to_bool(value)

    def test_client_name_in_querystring(self):
        pool = redis.ConnectionPool.from_url("redis://location?client_name=test-client")
        assert pool.connection_kwargs["client_name"] == "test-client"

    def test_querystring_value_percent_decoded_once(self):
        # A single percent-encoded sequence is decoded exactly once.
        pool = redis.ConnectionPool.from_url(
            "redis://location?client_name=worker%20name"
        )
        assert pool.connection_kwargs["client_name"] == "worker name"

    def test_querystring_value_not_double_percent_decoded(self):
        # A literal percent sign in a query value (encoded as %2520) must survive
        # as "%20" rather than being decoded a second time into a space. See #4208.
        pool = redis.ConnectionPool.from_url(
            "redis://location?client_name=worker%2520name"
        )
        assert pool.connection_kwargs["client_name"] == "worker%20name"

    def test_invalid_extra_typed_querystring_options(self):
        with pytest.raises(ValueError):
            redis.ConnectionPool.from_url(
                "redis://localhost/2?socket_timeout=_&socket_connect_timeout=abc"
            )

    def test_retry_on_error_querystring(self):
        pool = redis.ConnectionPool.from_url(
            "redis://localhost?retry_on_error=ConnectionError"
        )
        assert pool.connection_kwargs["retry_on_error"] == [redis.ConnectionError]

    def test_retry_on_error_querystring_multiple(self):
        pool = redis.ConnectionPool.from_url(
            "redis://localhost?retry_on_error=ConnectionError,TimeoutError"
        )
        assert pool.connection_kwargs["retry_on_error"] == [
            redis.ConnectionError,
            redis.TimeoutError,
        ]

    def test_retry_on_error_querystring_brackets(self):
        pool = redis.ConnectionPool.from_url(
            "redis://localhost?retry_on_error=[ConnectionError,TimeoutError]"
        )
        assert pool.connection_kwargs["retry_on_error"] == [
            redis.ConnectionError,
            redis.TimeoutError,
        ]

    def test_retry_on_error_querystring_blank(self):
        with pytest.raises(ValueError, match="Invalid value for 'retry_on_error'"):
            redis.ConnectionPool.from_url("redis://localhost?retry_on_error=,")

    def test_retry_on_error_querystring_invalid(self):
        with pytest.raises(ValueError, match="Invalid value for 'retry_on_error'"):
            redis.ConnectionPool.from_url(
                "redis://localhost?retry_on_error=NotARealError"
            )

    def test_from_url_retry_on_error(self):
        client = redis.Redis.from_url(
            "redis://localhost?retry_on_error=ConnectionError"
        )
        assert client.connection_pool.connection_kwargs["retry_on_error"] == [
            redis.ConnectionError
        ]

    def test_extra_querystring_options(self):
        pool = redis.ConnectionPool.from_url("redis://localhost?a=1&b=2")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs, {"host": "localhost", "a": "1", "b": "2"}
        )

    def test_ismaster_querystring(self):
        pool = redis.ConnectionPool.from_url("redis://localhost/1?is_master=0")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs, {"host": "localhost", "db": 1, "is_master": False}
        )
        pool = redis.ConnectionPool.from_url("redis://localhost/1?is_master=false")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs, {"host": "localhost", "db": 1, "is_master": False}
        )

    def test_calling_from_subclass_returns_correct_instance(self):
        pool = redis.BlockingConnectionPool.from_url("redis://localhost")
        assert isinstance(pool, redis.BlockingConnectionPool)

    def test_client_creates_connection_pool(self):
        r = redis.Redis.from_url("redis://myhost")
        assert r.connection_pool.connection_class == redis.Connection
        assert_kwargs_subset(r.connection_pool.connection_kwargs, {"host": "myhost"})

    def test_default_protocol_enables_maint_notifications(self):
        """When ``protocol`` is unspecified the pool resolves to RESP3 and
        auto-enables maintenance notifications, injecting handler keys into
        ``connection_kwargs``."""
        pool = redis.ConnectionPool.from_url("redis://localhost")
        kwargs = pool.connection_kwargs
        assert kwargs.get("host") == "localhost"
        # ``protocol=None`` (i.e., absent from the URL) must be preserved on
        # the pool kwargs so higher layers can distinguish "empty" from an
        # explicit user choice.
        assert kwargs.get("protocol") is None
        assert isinstance(
            kwargs.get("maint_notifications_config"), MaintNotificationsConfig
        )
        assert isinstance(
            kwargs.get("maint_notifications_pool_handler"),
            MaintNotificationsPoolHandler,
        )
        assert "orig_host_address" in kwargs
        assert "orig_socket_timeout" in kwargs
        assert "orig_socket_connect_timeout" in kwargs

    def test_explicit_resp2_does_not_enable_maint_notifications(self):
        """Pinning ``protocol=2`` keeps the legacy behavior — no maintenance
        notifications keys are injected."""
        pool = redis.ConnectionPool.from_url("redis://localhost?protocol=2")
        kwargs = pool.connection_kwargs
        assert kwargs.get("host") == "localhost"
        assert kwargs.get("protocol") == 2
        assert "maint_notifications_config" not in kwargs
        assert "maint_notifications_pool_handler" not in kwargs
        assert "orig_host_address" not in kwargs

    def test_explicit_resp3_enables_maint_notifications(self):
        """Pinning ``protocol=3`` enables maintenance notifications in the
        same way as the default (unspecified) case."""
        pool = redis.ConnectionPool.from_url("redis://localhost?protocol=3")
        kwargs = pool.connection_kwargs
        assert kwargs.get("protocol") == 3
        assert isinstance(
            kwargs.get("maint_notifications_config"), MaintNotificationsConfig
        )

    def test_invalid_scheme_raises_error(self):
        with pytest.raises(ValueError) as cm:
            redis.ConnectionPool.from_url("localhost")
        assert str(cm.value) == (
            "Redis URL must specify one of the following schemes "
            "(redis://, rediss://, unix://)"
        )

    def test_invalid_scheme_raises_error_when_double_slash_missing(self):
        with pytest.raises(ValueError) as cm:
            redis.ConnectionPool.from_url("redis:foo.bar.com:12345")
        assert str(cm.value) == (
            "Redis URL must specify one of the following schemes "
            "(redis://, rediss://, unix://)"
        )

    def test_uppercase_scheme_is_accepted(self):
        # URL schemes are case-insensitive (RFC 3986)
        pool = redis.ConnectionPool.from_url("REDIS://my.host")
        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "my.host"})

        ssl_pool = redis.ConnectionPool.from_url("REDISS://my.host")
        assert ssl_pool.connection_class == redis.SSLConnection
        assert_kwargs_subset(ssl_pool.connection_kwargs, {"host": "my.host"})

        unix_pool = redis.ConnectionPool.from_url("UNIX:///tmp/redis.sock")
        assert unix_pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(unix_pool.connection_kwargs, {"path": "/tmp/redis.sock"})


@pytest.mark.fixed_client
class TestBlockingConnectionPoolURLParsing:
    def test_extra_typed_querystring_options(self):
        pool = redis.BlockingConnectionPool.from_url(
            "redis://localhost/2?socket_timeout=20&socket_connect_timeout=10"
            "&socket_keepalive=&retry_on_timeout=Yes&max_connections=10&timeout=42"
        )

        assert pool.connection_class == redis.Connection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "host": "localhost",
                "db": 2,
                "socket_timeout": 20.0,
                "socket_connect_timeout": 10.0,
                "retry_on_timeout": True,
            },
        )
        assert pool.max_connections == 10
        assert pool.timeout == 42.0

    def test_invalid_extra_typed_querystring_options(self):
        with pytest.raises(ValueError):
            redis.BlockingConnectionPool.from_url(
                "redis://localhost/2?timeout=_not_a_float_"
            )


@pytest.mark.fixed_client
class TestConnectionPoolUnixSocketURLParsing:
    def test_defaults(self):
        pool = redis.ConnectionPool.from_url("unix:///socket")
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(pool.connection_kwargs, {"path": "/socket"})

    def test_client_disables_maint_notifications(self):
        client = redis.Redis(unix_socket_path="/socket")
        pool = client.connection_pool

        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(pool.connection_kwargs, {"path": "/socket"})
        assert pool.maint_notifications_enabled() is None
        assert "maint_notifications_config" not in pool.connection_kwargs
        assert "maint_notifications_pool_handler" not in pool.connection_kwargs

    def test_client_enables_client_side_caching(self):
        resolver = StaticMetadataResolver()
        client = redis.Redis(
            unix_socket_path="/socket",
            protocol=3,
            cache_config=CacheConfig(),
            metadata_resolver=resolver,
        )
        pool = client.connection_pool

        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert client.get_cache() is not None
        assert pool.metadata_resolver is resolver
        assert isinstance(pool.make_connection(), CacheProxyConnection)

    def test_from_url_enables_client_side_caching(self):
        pool = redis.ConnectionPool.from_url(
            "unix:///socket?protocol=3", cache_config=CacheConfig()
        )

        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert pool.cache is not None
        assert isinstance(pool.make_connection(), CacheProxyConnection)

    def test_client_respects_disabled_maint_notifications_config(self):
        client = redis.Redis(
            unix_socket_path="/socket",
            maint_notifications_config=MaintNotificationsConfig(enabled=False),
        )
        pool = client.connection_pool

        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(pool.connection_kwargs, {"path": "/socket"})
        assert pool.maint_notifications_enabled() is None
        assert pool._maint_notifications_pool_handler is None
        # The disabled config is consumed by ConnectionPool and should not be
        # propagated to individual Unix socket connections.
        assert "maint_notifications_config" not in pool.connection_kwargs
        assert "maint_notifications_pool_handler" not in pool.connection_kwargs

    def test_client_rejects_enabled_maint_notifications_config(self):
        with pytest.raises(
            redis.RedisError,
            match=(
                "Maintenance notifications are not supported with Unix "
                "domain socket connections"
            ),
        ):
            redis.Redis(
                unix_socket_path="/socket",
                maint_notifications_config=MaintNotificationsConfig(enabled=True),
            )

    def test_pool_rejects_enabled_maint_notifications_config(self):
        with pytest.raises(
            redis.RedisError,
            match=(
                "Maintenance notifications are not supported with "
                ".*UnixDomainSocketConnection"
            ),
        ):
            redis.ConnectionPool(
                connection_class=redis.UnixDomainSocketConnection,
                path="/socket",
                maint_notifications_config=MaintNotificationsConfig(enabled=True),
            )

    def test_pool_disables_default_maint_notifications(self):
        pool = redis.ConnectionPool(
            connection_class=redis.UnixDomainSocketConnection,
            path="/socket",
            protocol=3,
        )

        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(pool.connection_kwargs, {"path": "/socket", "protocol": 3})
        assert pool.maint_notifications_enabled() is None
        assert pool._maint_notifications_pool_handler is None
        assert "maint_notifications_config" not in pool.connection_kwargs
        assert "maint_notifications_pool_handler" not in pool.connection_kwargs

    def test_default_config_client_executes_commands_without_maint_notifications(self):
        client = redis.Redis(unix_socket_path="/socket")
        key = "redis-py:unix-socket-default-config"
        responses = [
            {"proto": 3},
            b"OK",
            b"OK",
            b"PONG",
            b"OK",
            b"value",
        ]
        socket_mock = mock.MagicMock()

        with (
            mock.patch.object(
                redis.UnixDomainSocketConnection, "_connect", return_value=socket_mock
            ),
            mock.patch.object(
                redis.UnixDomainSocketConnection, "can_read", return_value=False
            ),
            mock.patch.object(
                redis.UnixDomainSocketConnection, "send_command"
            ) as send_command,
            mock.patch.object(
                redis.UnixDomainSocketConnection, "read_response", side_effect=responses
            ),
            mock.patch.object(
                redis.UnixDomainSocketConnection, "_enable_maintenance_notifications"
            ) as enable,
        ):
            assert client.ping() is True
            assert client.set(key, "value") is True
            assert client.get(key) == b"value"

        client.close()
        enable.assert_not_called()
        sent_commands = [command.args for command in send_command.call_args_list]
        assert ("PING",) in sent_commands
        assert ("SET", key, "value") in sent_commands
        assert ("GET", key) in sent_commands
        for command in sent_commands:
            assert command[:2] != ("CLIENT", "MAINT_NOTIFICATIONS")

    def test_connection_does_not_activate_maint_notifications(self):
        pool = redis.ConnectionPool(
            connection_class=redis.UnixDomainSocketConnection,
            path="/socket",
        )
        conn = pool.make_connection()

        with mock.patch.object(conn, "_enable_maintenance_notifications") as enable:
            conn.activate_maint_notifications_handling_if_enabled()

        enable.assert_not_called()

    @skip_if_server_version_lt("6.0.0")
    def test_username(self):
        pool = redis.ConnectionPool.from_url("unix://myuser:@/socket")
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(
            pool.connection_kwargs, {"path": "/socket", "username": "myuser"}
        )

    @skip_if_server_version_lt("6.0.0")
    def test_quoted_username(self):
        pool = redis.ConnectionPool.from_url(
            "unix://%2Fmyuser%2F%2B name%3D%24+:@/socket"
        )
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "path": "/socket",
                "username": "/myuser/+ name=$+",
            },
        )

    def test_password(self):
        pool = redis.ConnectionPool.from_url("unix://:mypassword@/socket")
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(
            pool.connection_kwargs, {"path": "/socket", "password": "mypassword"}
        )

    def test_quoted_password(self):
        pool = redis.ConnectionPool.from_url(
            "unix://:%2Fmypass%2F%2B word%3D%24+@/socket"
        )
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "path": "/socket",
                "password": "/mypass/+ word=$+",
            },
        )

    def test_quoted_path(self):
        pool = redis.ConnectionPool.from_url(
            "unix://:mypassword@/my%2Fpath%2Fto%2F..%2F+_%2B%3D%24ocket"
        )
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(
            pool.connection_kwargs,
            {
                "path": "/my/path/to/../+_+=$ocket",
                "password": "mypassword",
            },
        )

    def test_db_as_argument(self):
        pool = redis.ConnectionPool.from_url("unix:///socket", db=1)
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(pool.connection_kwargs, {"path": "/socket", "db": 1})

    def test_db_in_querystring(self):
        pool = redis.ConnectionPool.from_url("unix:///socket?db=2", db=1)
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(pool.connection_kwargs, {"path": "/socket", "db": 2})

    def test_client_name_in_querystring(self):
        pool = redis.ConnectionPool.from_url("redis://location?client_name=test-client")
        assert pool.connection_kwargs["client_name"] == "test-client"

    def test_extra_querystring_options(self):
        pool = redis.ConnectionPool.from_url("unix:///socket?a=1&b=2")
        assert pool.connection_class == redis.UnixDomainSocketConnection
        assert_kwargs_subset(
            pool.connection_kwargs, {"path": "/socket", "a": "1", "b": "2"}
        )

    def test_connection_class_override(self):
        class MyConnection(redis.UnixDomainSocketConnection):
            pass

        pool = redis.ConnectionPool.from_url(
            "unix:///socket", connection_class=MyConnection
        )
        assert pool.connection_class == MyConnection


@pytest.mark.fixed_client
@pytest.mark.skipif(not SSL_AVAILABLE, reason="SSL not installed")
class TestSSLConnectionURLParsing:
    def test_host(self):
        pool = redis.ConnectionPool.from_url("rediss://my.host")
        assert pool.connection_class == redis.SSLConnection
        assert_kwargs_subset(pool.connection_kwargs, {"host": "my.host"})

    def test_connection_class_override(self):
        class MyConnection(redis.SSLConnection):
            pass

        pool = redis.ConnectionPool.from_url(
            "rediss://my.host", connection_class=MyConnection
        )
        assert pool.connection_class == MyConnection

    def test_cert_reqs_options(self):
        class DummyConnectionPool(redis.ConnectionPool):
            def get_connection(self):
                return self.make_connection()

        pool = DummyConnectionPool.from_url("rediss://?ssl_cert_reqs=none")
        assert pool.get_connection().cert_reqs == ssl.CERT_NONE

        pool = DummyConnectionPool.from_url("rediss://?ssl_cert_reqs=optional")
        assert pool.get_connection().cert_reqs == ssl.CERT_OPTIONAL

        pool = DummyConnectionPool.from_url("rediss://?ssl_cert_reqs=required")
        assert pool.get_connection().cert_reqs == ssl.CERT_REQUIRED

        pool = DummyConnectionPool.from_url("rediss://?ssl_check_hostname=False")
        assert pool.get_connection().check_hostname is False

        pool = DummyConnectionPool.from_url("rediss://?ssl_check_hostname=True")
        assert pool.get_connection().check_hostname is True

    def test_ocsp_options(self):
        pool = redis.ConnectionPool.from_url(
            "rediss://my.host?ssl_validate_ocsp=True&ssl_validate_ocsp_stapled=False"
        )
        assert_kwargs_subset(
            pool.connection_kwargs,
            {"ssl_validate_ocsp": True, "ssl_validate_ocsp_stapled": False},
        )

    def test_ssl_flags_config_parsing(self):
        class DummyConnectionPool(redis.ConnectionPool):
            def get_connection(self):
                return self.make_connection()

        pool = DummyConnectionPool.from_url(
            "rediss://?ssl_include_verify_flags=VERIFY_X509_STRICT,VERIFY_CRL_CHECK_CHAIN"
        )

        assert pool.get_connection().ssl_include_verify_flags == [
            ssl.VerifyFlags.VERIFY_X509_STRICT,
            ssl.VerifyFlags.VERIFY_CRL_CHECK_CHAIN,
        ]

        pool = DummyConnectionPool.from_url(
            "rediss://?ssl_include_verify_flags=[VERIFY_X509_STRICT, VERIFY_CRL_CHECK_CHAIN]"
        )

        assert pool.get_connection().ssl_include_verify_flags == [
            ssl.VerifyFlags.VERIFY_X509_STRICT,
            ssl.VerifyFlags.VERIFY_CRL_CHECK_CHAIN,
        ]

        pool = DummyConnectionPool.from_url(
            "rediss://?ssl_exclude_verify_flags=VERIFY_X509_STRICT, VERIFY_CRL_CHECK_CHAIN"
        )

        assert pool.get_connection().ssl_exclude_verify_flags == [
            ssl.VerifyFlags.VERIFY_X509_STRICT,
            ssl.VerifyFlags.VERIFY_CRL_CHECK_CHAIN,
        ]

        pool = DummyConnectionPool.from_url(
            "rediss://?ssl_include_verify_flags=VERIFY_X509_STRICT, VERIFY_CRL_CHECK_CHAIN&ssl_exclude_verify_flags=VERIFY_CRL_CHECK_LEAF"
        )

        assert pool.get_connection().ssl_include_verify_flags == [
            ssl.VerifyFlags.VERIFY_X509_STRICT,
            ssl.VerifyFlags.VERIFY_CRL_CHECK_CHAIN,
        ]
        assert pool.get_connection().ssl_exclude_verify_flags == [
            ssl.VerifyFlags.VERIFY_CRL_CHECK_LEAF,
        ]

    def test_ssl_flags_config_invalid_flag(self):
        class DummyConnectionPool(redis.ConnectionPool):
            def get_connection(self):
                return self.make_connection()

        with pytest.raises(ValueError):
            DummyConnectionPool.from_url(
                "rediss://?ssl_include_verify_flags=[VERIFY_X509,VERIFY_CRL_CHECK_CHAIN]"
            )

        with pytest.raises(ValueError):
            DummyConnectionPool.from_url(
                "rediss://?ssl_exclude_verify_flags=[VERIFY_X509_STRICT1, VERIFY_CRL_CHECK_CHAIN]"
            )


class TestConnection:
    @pytest.mark.fixed_client
    def test_on_connect_error(self):
        """
        An error in Connection.on_connect should disconnect from the server
        see for details: https://github.com/andymccurdy/redis-py/issues/368
        """
        # this assumes the Redis server being tested against doesn't have
        # 9999 databases ;)
        bad_connection = redis.Redis(db=9999)
        # an error should be raised on connect
        with pytest.raises(redis.RedisError):
            bad_connection.info()
        pool = bad_connection.connection_pool
        assert len(pool._available_connections) == 1
        assert not pool._available_connections[0]._sock

    @pytest.mark.onlynoncluster
    @skip_if_server_version_lt("2.8.8")
    @skip_if_redis_enterprise()
    def test_busy_loading_disconnects_socket(self, r):
        """
        If Redis raises a LOADING error, the connection should be
        disconnected and a BusyLoadingError raised
        """
        with pytest.raises(redis.BusyLoadingError):
            r.execute_command("DEBUG", "ERROR", "LOADING fake message")
        assert not r.connection._sock

    @pytest.mark.onlynoncluster
    @skip_if_server_version_lt("2.8.8")
    @skip_if_redis_enterprise()
    def test_busy_loading_from_pipeline_immediate_command(self, r):
        """
        BusyLoadingErrors should raise from Pipelines that execute a
        command immediately, like WATCH does.
        """
        pipe = r.pipeline()
        with pytest.raises(redis.BusyLoadingError):
            pipe.immediate_execute_command("DEBUG", "ERROR", "LOADING fake message")
        pool = r.connection_pool
        assert pipe.connection
        assert pipe.connection in pool._in_use_connections
        assert not pipe.connection._sock

    @pytest.mark.onlynoncluster
    @skip_if_server_version_lt("2.8.8")
    @skip_if_redis_enterprise()
    def test_busy_loading_from_pipeline(self, r):
        """
        BusyLoadingErrors should be raised from a pipeline execution
        regardless of the raise_on_error flag.
        """
        pipe = r.pipeline()
        pipe.execute_command("DEBUG", "ERROR", "LOADING fake message")
        with pytest.raises(redis.BusyLoadingError):
            pipe.execute()
        pool = r.connection_pool
        assert not pipe.connection
        assert len(pool._available_connections) == 1
        assert not pool._available_connections[0]._sock

    @skip_if_server_version_lt("2.8.8")
    @skip_if_redis_enterprise()
    def test_read_only_error(self, r):
        "READONLY errors get turned into ReadOnlyError exceptions"
        # A cluster client retries a READONLY reply of a primary: only the
        # mapping is tested here
        r.set_retry(Retry(NoBackoff(), 0))
        with pytest.raises(redis.ReadOnlyError):
            r.execute_command("DEBUG", "ERROR", "READONLY blah blah")

    @skip_if_redis_enterprise()
    def test_oom_error(self, r):
        "OOM errors get turned into OutOfMemoryError exceptions"
        with pytest.raises(redis.OutOfMemoryError):
            # note: don't use the DEBUG OOM command since it's not the same
            # as the db being full
            r.execute_command("DEBUG", "ERROR", "OOM blah blah")

    @pytest.mark.fixed_client
    def test_connect_from_url_tcp(self):
        connection = redis.Redis.from_url("redis://localhost:6379?db=0")
        pool = connection.connection_pool

        match = re.match(
            r"< .*?([^\.]+) \( < .*?([^\.]+) \( (.+) \) > \) >", repr(pool), re.VERBOSE
        )
        pool_name, conn_name, kwargs_str = match.groups()
        assert pool_name == "ConnectionPool"
        assert conn_name == "Connection"
        # ``kwargs_str`` may contain extra auto-injected keys (e.g. maintenance
        # notifications fields when the pool resolves to RESP3); only assert
        # the URL-parsed pieces are present.
        for token in ("db=0", "host=localhost", "port=6379"):
            assert token in kwargs_str

    @pytest.mark.fixed_client
    def test_connect_from_url_unix(self):
        connection = redis.Redis.from_url("unix:///path/to/socket")
        pool = connection.connection_pool

        match = re.match(
            r"< .*?([^\.]+) \( < .*?([^\.]+) \( (.+) \) > \) >", repr(pool), re.VERBOSE
        )
        pool_name, conn_name, kwargs_str = match.groups()
        assert pool_name == "ConnectionPool"
        assert conn_name == "UnixDomainSocketConnection"
        assert "path=/path/to/socket" in kwargs_str

    @skip_if_redis_enterprise()
    def test_connect_no_auth_configured(self, r):
        """
        AuthenticationError should be raised when the server is not configured with auth
        but credentials are supplied by the user.
        """
        # Redis < 6
        with pytest.raises(redis.AuthenticationError):
            r.execute_command(
                "DEBUG", "ERROR", "ERR Client sent AUTH, but no password is set"
            )

        # Redis >= 6
        with pytest.raises(redis.AuthenticationError):
            r.execute_command(
                "DEBUG",
                "ERROR",
                "ERR AUTH <password> called without any password "
                "configured for the default user. Are you sure "
                "your configuration is correct?",
            )

    @skip_if_redis_enterprise()
    def test_connect_invalid_auth_credentials_supplied(self, r):
        """
        AuthenticationError should be raised when sending invalid username/password
        """
        # Redis < 6
        with pytest.raises(redis.AuthenticationError):
            r.execute_command("DEBUG", "ERROR", "ERR invalid password")

        # Redis >= 6
        with pytest.raises(redis.AuthenticationError):
            r.execute_command("DEBUG", "ERROR", "WRONGPASS")


@pytest.mark.onlynoncluster
class TestMultiConnectionClient:
    @pytest.fixture()
    def r(self, request):
        return _get_client(redis.Redis, request, single_connection_client=False)

    def test_multi_connection_command(self, r):
        assert not r.connection
        assert r.set("a", "123")
        assert r.get("a") == b"123"


@pytest.mark.onlynoncluster
class TestHealthCheck:
    interval = 60

    @pytest.fixture()
    def r(self, request):
        return _get_client(redis.Redis, request, health_check_interval=self.interval)

    def assert_interval_advanced(self, connection, start):
        # next_health_check is set from the clock when a reply is read,
        # which happens between `start` and now
        now = time.monotonic()
        assert (
            start + self.interval <= connection.next_health_check <= now + self.interval
        )

    def test_health_check_runs(self, r):
        r.connection.next_health_check = time.monotonic() - 1
        start = time.monotonic()
        r.connection.check_health()
        self.assert_interval_advanced(r.connection, start)

    def test_arbitrary_command_invokes_health_check(self, r):
        # invoke a command to make sure the connection is entirely setup
        r.get("foo")
        r.connection.next_health_check = time.monotonic() - 1
        start = time.monotonic()
        with mock.patch.object(
            r.connection, "send_command", wraps=r.connection.send_command
        ) as m:
            r.get("foo")
            m.assert_called_with("PING", check_health=False)

        self.assert_interval_advanced(r.connection, start)

    def test_arbitrary_command_advances_next_health_check(self, r):
        r.get("foo")
        next_health_check = r.connection.next_health_check
        r.get("foo")
        assert next_health_check < r.connection.next_health_check

    def test_health_check_not_invoked_within_interval(self, r):
        r.get("foo")
        with mock.patch.object(
            r.connection, "send_command", wraps=r.connection.send_command
        ) as m:
            r.get("foo")
            ping_call_spec = (("PING",), {"check_health": False})
            assert ping_call_spec not in m.call_args_list

    def test_health_check_in_pipeline(self, r):
        with r.pipeline(transaction=False) as pipe:
            pipe.connection = pipe.connection_pool.get_connection()
            pipe.connection.next_health_check = 0
            with mock.patch.object(
                pipe.connection, "send_command", wraps=pipe.connection.send_command
            ) as m:
                responses = pipe.set("foo", "bar").get("foo").execute()
                m.assert_any_call("PING", check_health=False)
                assert responses == [True, b"bar"]

    def test_health_check_in_transaction(self, r):
        with r.pipeline(transaction=True) as pipe:
            pipe.connection = pipe.connection_pool.get_connection()
            pipe.connection.next_health_check = 0
            with mock.patch.object(
                pipe.connection, "send_command", wraps=pipe.connection.send_command
            ) as m:
                responses = pipe.set("foo", "bar").get("foo").execute()
                m.assert_any_call("PING", check_health=False)
                assert responses == [True, b"bar"]

    def test_health_check_in_watched_pipeline(self, r):
        r.set("foo", "bar")
        with r.pipeline(transaction=False) as pipe:
            pipe.connection = pipe.connection_pool.get_connection()
            pipe.connection.next_health_check = 0
            with mock.patch.object(
                pipe.connection, "send_command", wraps=pipe.connection.send_command
            ) as m:
                start = time.monotonic()
                pipe.watch("foo")
                # the health check should be called when watching
                m.assert_called_with("PING", check_health=False)
                self.assert_interval_advanced(pipe.connection, start)
                assert pipe.get("foo") == b"bar"

                # reset the mock to clear the call list and schedule another
                # health check
                m.reset_mock()
                pipe.connection.next_health_check = 0

                pipe.multi()
                responses = pipe.set("foo", "not-bar").get("foo").execute()
                assert responses == [True, b"not-bar"]
                m.assert_any_call("PING", check_health=False)

    def test_health_check_in_pubsub_before_subscribe(self, r):
        "A health check happens before the first [p]subscribe"
        p = r.pubsub()
        p.connection = p.connection_pool.get_connection()
        p.connection.next_health_check = 0
        with mock.patch.object(
            p.connection, "send_command", wraps=p.connection.send_command
        ) as m:
            assert not p.subscribed
            start = time.monotonic()
            p.subscribe("foo")
            # the connection is not yet in pubsub mode, so the normal
            # ping/pong within connection.send_command should check
            # the health of the connection
            m.assert_any_call("PING", check_health=False)
            self.assert_interval_advanced(p.connection, start)

            subscribe_message = wait_for_message(p)
            assert subscribe_message["type"] == "subscribe"

    def test_health_check_in_pubsub_after_subscribed(self, r):
        """
        Pubsub can handle a new subscribe when it's time to check the
        connection health
        """
        p = r.pubsub()
        p.connection = p.connection_pool.get_connection()
        p.connection.next_health_check = 0
        with mock.patch.object(
            p.connection, "send_command", wraps=p.connection.send_command
        ) as m:
            start = time.monotonic()
            p.subscribe("foo")
            subscribe_message = wait_for_message(p)
            assert subscribe_message["type"] == "subscribe"
            self.assert_interval_advanced(p.connection, start)
            # because we weren't subscribed when sending the subscribe
            # message to 'foo', the connection's standard check_health ran
            # prior to subscribing.
            m.assert_any_call("PING", check_health=False)

            p.connection.next_health_check = 0
            m.reset_mock()

            start = time.monotonic()
            p.subscribe("bar")
            # the second subscribe issues exactly only command (the subscribe)
            # and the health check is not invoked
            m.assert_called_once_with("SUBSCRIBE", "bar", check_health=False)

            # since no message has been read since the health check was
            # reset, it should still be 0
            assert p.connection.next_health_check == 0

            subscribe_message = wait_for_message(p)
            assert subscribe_message["type"] == "subscribe"
            assert p.get_message(timeout=1) is None
            # now that the connection is subscribed, the pubsub health
            # check should have taken over and include the HEALTH_CHECK_MESSAGE
            m.assert_any_call("PING", p.HEALTH_CHECK_MESSAGE, check_health=False)
            self.assert_interval_advanced(p.connection, start)

    def test_health_check_in_pubsub_poll(self, r):
        """
        Polling a pubsub connection that's subscribed will regularly
        check the connection's health.
        """
        p = r.pubsub()
        p.connection = p.connection_pool.get_connection()
        with mock.patch.object(
            p.connection, "send_command", wraps=p.connection.send_command
        ) as m:
            start = time.monotonic()
            p.subscribe("foo")
            subscribe_message = wait_for_message(p)
            assert subscribe_message["type"] == "subscribe"
            self.assert_interval_advanced(p.connection, start)

            # polling the connection before the health check interval
            # doesn't result in another health check
            m.reset_mock()
            next_health_check = p.connection.next_health_check
            # one poll is enough: every get_message runs check_health first
            assert p.get_message(timeout=0) is None
            assert p.connection.next_health_check == next_health_check
            m.assert_not_called()

            # reset the health check and poll again
            # we should not receive a pong message, but the next_health_check
            # should be advanced
            p.connection.next_health_check = 0
            start = time.monotonic()
            assert p.get_message(timeout=1) is None
            m.assert_called_with("PING", p.HEALTH_CHECK_MESSAGE, check_health=False)
            self.assert_interval_advanced(p.connection, start)


@pytest.mark.fixed_client
class TestConnectionPoolReleasedEventEmission:
    """Tests for AfterConnectionReleasedEvent emission from ConnectionPool."""

    def test_connection_released_event_emitted_on_release(self):
        """Test that AfterConnectionReleasedEvent is emitted when releasing a connection."""
        event_dispatcher = EventDispatcher()
        listener = MagicMock(spec=EventListenerInterface)
        event_dispatcher.register_listeners(
            {
                AfterConnectionReleasedEvent: [listener],
            }
        )

        pool = redis.ConnectionPool(
            connection_class=DummyConnection,
            event_dispatcher=event_dispatcher,
        )

        conn = pool.get_connection()
        pool.release(conn)

        listener.listen.assert_called_once()
        event = listener.listen.call_args[0][0]
        assert isinstance(event, AfterConnectionReleasedEvent)

    def test_connection_released_event_not_emitted_for_foreign_connection(self):
        """Test that AfterConnectionReleasedEvent is NOT emitted for connections not owned by pool."""
        event_dispatcher = EventDispatcher()
        listener = MagicMock(spec=EventListenerInterface)
        event_dispatcher.register_listeners(
            {
                AfterConnectionReleasedEvent: [listener],
            }
        )

        pool = redis.ConnectionPool(
            connection_class=DummyConnection,
            event_dispatcher=event_dispatcher,
        )

        # Create a connection that doesn't belong to this pool
        foreign_conn = DummyConnection()

        pool.release(foreign_conn)

        # Event should NOT be emitted for foreign connection
        listener.listen.assert_not_called()


def _lock_is_free(lock) -> bool:
    """Whether another thread could take ``lock`` (an RLock is reentrant)."""
    result = []

    def probe():
        acquired = lock.acquire(blocking=False)
        if acquired:
            lock.release()
        result.append(acquired)

    thread = Thread(target=probe)
    thread.start()
    thread.join()
    return result[0]


@pytest.mark.fixed_client
class TestDeferredReAuthOnRelease:
    """A deferred AUTH runs on release and never fails a finished command."""

    @staticmethod
    def _in_use_connection_with_pending_auth(pool, read_response):
        connection = Connection()
        # Connected and through the handshake, as far as re_auth() can tell
        connection._sock = mock.Mock()
        connection._needs_auth = False
        connection.send_command = mock.Mock()
        connection.read_response = mock.Mock(side_effect=read_response)
        token = mock.Mock()
        token.try_get.return_value = "oid"
        token.get_value.return_value = "value"
        connection.set_re_auth_token(token)
        pool._in_use_connections.add(connection)
        return connection, token

    @staticmethod
    def _use_again(pool, connection):
        pool._available_connections.remove(connection)
        pool._in_use_connections.add(connection)

    @pytest.mark.parametrize(
        "error",
        [redis.AuthenticationError("rejected"), redis.ConnectionError("closed")],
    )
    def test_failed_auth_keeps_the_token_pending_and_does_not_fail_the_release(
        self, error
    ):
        pool = redis.ConnectionPool()
        connection, token = self._in_use_connection_with_pending_auth(pool, error)

        pool.release(connection)

        assert connection in pool._available_connections
        assert connection._re_auth_token is token

        # The next release retries it, and clears it once accepted
        connection.read_response.side_effect = None
        connection.read_response.return_value = b"OK"
        self._use_again(pool, connection)
        pool.release(connection)

        assert connection.send_command.call_count == 2
        assert connection._re_auth_token is None

    @pytest.mark.parametrize("credentials, auth_args", RE_AUTH_CREDENTIALS)
    def test_deferred_auth_sends_what_the_credential_provider_passed(
        self, credentials, auth_args
    ):
        pool = redis.ConnectionPool()
        connection, _ = self._in_use_connection_with_pending_auth(pool, b"OK")
        connection.set_re_auth_token(credentials)

        pool.release(connection)

        connection.send_command.assert_called_once_with("AUTH", *auth_args)
        assert connection._re_auth_token is None

    def test_disconnected_connection_is_not_reconnected_to_send_the_auth(self):
        pool = redis.ConnectionPool()
        connection, token = self._in_use_connection_with_pending_auth(pool, b"OK")
        connection._sock = None

        pool.release(connection)

        connection.send_command.assert_not_called()
        assert connection._re_auth_token is token

    def test_connection_marked_for_reconnect_skips_the_auth(self):
        """Its socket is about to be replaced, and may be slow or gone."""
        pool = redis.ConnectionPool()
        connection, token = self._in_use_connection_with_pending_auth(pool, b"OK")
        connection.mark_for_reconnect()
        connection.disconnect = mock.Mock()

        pool.release(connection)

        connection.send_command.assert_not_called()
        connection.disconnect.assert_called_once()
        assert connection._re_auth_token is token

    def test_connection_the_pool_no_longer_owns_skips_the_auth(self):
        """
        It is disconnected instead of returned, like a Sentinel connection to
        the old master.
        """
        pool = redis.ConnectionPool()
        connection, _ = self._in_use_connection_with_pending_auth(pool, b"OK")
        connection.disconnect = mock.Mock()

        with mock.patch.object(pool, "owns_connection", return_value=False):
            pool.release(connection)

        connection.send_command.assert_not_called()
        connection.disconnect.assert_called_once()
        assert connection not in pool._available_connections

    def test_new_socket_replaces_the_pending_auth(self):
        """The handshake of a new socket authenticates with current credentials."""
        connection = Connection()
        connection.set_re_auth_token(mock.Mock())

        with (
            mock.patch.object(connection, "_connect", return_value=mock.Mock()),
            mock.patch.object(connection, "on_connect_check_health"),
        ):
            connection.connect()

        assert connection._re_auth_token is None

    def test_auth_runs_before_the_connection_is_free_and_outside_the_lock(self):
        pool = redis.ConnectionPool()
        observed = []

        def read_response():
            observed.append(
                (connection in pool._available_connections, _lock_is_free(pool._lock))
            )
            return b"OK"

        connection, _ = self._in_use_connection_with_pending_auth(pool, read_response)

        pool.release(connection)

        assert observed == [(False, True)]
        assert connection in pool._available_connections

    def test_token_set_during_the_auth_stays_pending(self):
        pool = redis.ConnectionPool()
        newer = mock.Mock()

        def read_response():
            # A token renewal that lands while the AUTH is in flight
            connection.set_re_auth_token(newer)
            return b"OK"

        connection, _ = self._in_use_connection_with_pending_auth(pool, read_response)

        pool.release(connection)

        assert connection._re_auth_token is newer

    def test_listener_error_still_returns_the_connection(self):
        pool = redis.ConnectionPool()
        connection = pool.make_connection()
        pool._in_use_connections.add(connection)

        with mock.patch.object(
            pool._event_dispatcher, "dispatch", side_effect=RuntimeError("listener")
        ):
            with pytest.raises(RuntimeError, match="listener"):
                pool.release(connection)

        assert connection in pool._available_connections
        assert connection not in pool._in_use_connections
