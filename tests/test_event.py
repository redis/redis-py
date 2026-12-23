import asyncio
import logging
import threading
import time
from unittest.mock import Mock, AsyncMock

import pytest

from redis import event
from redis.credentials import StreamingCredentialProvider
from redis.event import (
    AfterPooledConnectionsInstantiationEvent,
    AfterPubSubConnectionInstantiationEvent,
    AfterSingleConnectionInstantiationEvent,
    ClientType,
    EventListenerInterface,
    EventDispatcher,
    AsyncEventListenerInterface,
    RegisterReAuthForPooledConnections,
    RegisterReAuthForPubSub,
    RegisterReAuthForSingleConnection,
)
from redis.exceptions import AuthenticationError, ConnectionError
from tests.conftest import RE_AUTH_CREDENTIALS


@pytest.mark.fixed_client
class TestEventDispatcher:
    def test_register_listeners(self):
        mock_event = Mock(spec=object)
        mock_event_listener = Mock(spec=EventListenerInterface)
        listener_called = 0

        def callback(event):
            nonlocal listener_called
            listener_called += 1

        mock_event_listener.listen = callback

        # Register via constructor
        dispatcher = EventDispatcher(
            event_listeners={type(mock_event): [mock_event_listener]}
        )
        dispatcher.dispatch(mock_event)

        assert listener_called == 1

        # Register additional listener for the same event
        mock_another_event_listener = Mock(spec=EventListenerInterface)
        mock_another_event_listener.listen = callback
        dispatcher.register_listeners(
            mappings={type(mock_event): [mock_another_event_listener]}
        )
        dispatcher.dispatch(mock_event)

        assert listener_called == 3

    async def test_register_listeners_async(self):
        mock_event = Mock(spec=object)
        mock_event_listener = AsyncMock(spec=AsyncEventListenerInterface)
        listener_called = 0

        async def callback(event):
            nonlocal listener_called
            listener_called += 1

        mock_event_listener.listen = callback

        # Register via constructor
        dispatcher = EventDispatcher(
            event_listeners={type(mock_event): [mock_event_listener]}
        )
        await dispatcher.dispatch_async(mock_event)

        assert listener_called == 1

        # Register additional listener for the same event
        mock_another_event_listener = Mock(spec=AsyncEventListenerInterface)
        mock_another_event_listener.listen = callback
        dispatcher.register_listeners(
            mappings={type(mock_event): [mock_another_event_listener]}
        )
        await dispatcher.dispatch_async(mock_event)

        assert listener_called == 3

    def test_listener_can_unregister_itself_during_dispatch(self):
        """Listener calling unregister_listeners from inside listen() must
        not deadlock (dispatch must not hold the lock across invocation)."""

        class _Evt:
            pass

        dispatcher = EventDispatcher()

        class SelfUnregisteringListener(EventListenerInterface):
            def __init__(self) -> None:
                self.calls = 0

            def listen(self, event: object) -> None:
                self.calls += 1
                dispatcher.unregister_listeners({type(event): [self]})

        listener = SelfUnregisteringListener()
        dispatcher.register_listeners({_Evt: [listener]})

        dispatcher.dispatch(_Evt())
        dispatcher.dispatch(_Evt())

        assert listener.calls == 1

    def test_listener_can_register_during_dispatch(self):
        """Listener calling register_listeners from inside listen() must
        not deadlock, and the newly registered listener must not receive
        the in-flight event (snapshot semantics)."""

        class _Evt:
            pass

        dispatcher = EventDispatcher()
        later_calls = 0

        class LateListener(EventListenerInterface):
            def listen(self, event: object) -> None:
                nonlocal later_calls
                later_calls += 1

        late = LateListener()

        class RegisteringListener(EventListenerInterface):
            def listen(self, event: object) -> None:
                dispatcher.register_listeners({type(event): [late]})

        dispatcher.register_listeners({_Evt: [RegisteringListener()]})

        dispatcher.dispatch(_Evt())
        assert later_calls == 0
        dispatcher.dispatch(_Evt())
        assert later_calls == 1

    async def test_listener_can_unregister_itself_during_dispatch_async(self):
        class _Evt:
            pass

        dispatcher = EventDispatcher()

        class SelfUnregisteringListener(AsyncEventListenerInterface):
            def __init__(self) -> None:
                self.calls = 0

            async def listen(self, event: object) -> None:
                self.calls += 1
                dispatcher.unregister_listeners({type(event): [self]})

        listener = SelfUnregisteringListener()
        dispatcher.register_listeners({_Evt: [listener]})

        await dispatcher.dispatch_async(_Evt())
        await dispatcher.dispatch_async(_Evt())

        assert listener.calls == 1

    async def test_listener_can_register_during_dispatch_async(self):
        class _Evt:
            pass

        dispatcher = EventDispatcher()
        later_calls = 0

        class LateListener(AsyncEventListenerInterface):
            async def listen(self, event: object) -> None:
                nonlocal later_calls
                later_calls += 1

        late = LateListener()

        class RegisteringListener(AsyncEventListenerInterface):
            async def listen(self, event: object) -> None:
                dispatcher.register_listeners({type(event): [late]})

        dispatcher.register_listeners({_Evt: [RegisteringListener()]})

        await dispatcher.dispatch_async(_Evt())
        assert later_calls == 0
        await dispatcher.dispatch_async(_Evt())
        assert later_calls == 1

    def test_dispatch_async_synchronizes_with_lock(self):
        """dispatch_async must snapshot listeners under self._lock so it
        synchronizes with register_listeners / unregister_listeners across
        threads and does not rely on a loop-bound asyncio.Lock."""

        class _Evt:
            pass

        dispatcher = EventDispatcher()
        called = threading.Event()
        completed = threading.Event()

        class RecordingListener(AsyncEventListenerInterface):
            async def listen(self, event: object) -> None:
                called.set()

        dispatcher.register_listeners({_Evt: [RecordingListener()]})

        # Hold _lock on the main thread while another thread runs dispatch_async
        # on its own event loop.
        def run_dispatch() -> None:
            asyncio.run(dispatcher.dispatch_async(_Evt()))
            completed.set()

        thread = threading.Thread(target=run_dispatch)
        with dispatcher._lock:
            thread.start()
            # Must stay blocked on _lock instead of snapshotting without it.
            assert not called.wait(timeout=0.1)
            assert not completed.is_set()

        thread.join(timeout=2)
        assert called.is_set()
        assert completed.is_set()


@pytest.mark.fixed_client
class TestRegisterReAuthForPooledConnections:
    async def test_failed_re_auth_does_not_stop_the_other_pools_async(self):
        credential_provider = Mock(spec=StreamingCredentialProvider)
        pools = [Mock(), Mock(), Mock()]
        pools[0].re_auth_callback = AsyncMock(side_effect=ConnectionError("first"))
        pools[1].re_auth_callback = AsyncMock(side_effect=ConnectionError("second"))
        pools[2].re_auth_callback = AsyncMock()
        token = Mock()

        RegisterReAuthForPooledConnections().listen(
            AfterPooledConnectionsInstantiationEvent(
                pools, ClientType.ASYNC, credential_provider
            )
        )
        re_auth = credential_provider.on_next.call_args.args[0]

        with pytest.raises(ConnectionError, match="first"):
            await re_auth(token)

        for pool in pools:
            pool.re_auth_callback.assert_awaited_once_with(token)

    @pytest.mark.parametrize("credentials, auth_args", RE_AUTH_CREDENTIALS)
    def test_pools_get_what_the_credential_provider_passed(
        self, credentials, auth_args
    ):
        credential_provider = Mock(spec=StreamingCredentialProvider)
        pool = Mock()

        RegisterReAuthForPooledConnections().listen(
            AfterPooledConnectionsInstantiationEvent(
                [pool], ClientType.SYNC, credential_provider
            )
        )
        credential_provider.on_next.call_args.args[0](credentials)

        pool.re_auth_callback.assert_called_once_with(credentials)


@pytest.mark.fixed_client
@pytest.mark.parametrize("credentials, auth_args", RE_AUTH_CREDENTIALS)
class TestRegisterReAuthForSingleConnection:
    def test_auth_sends_what_the_credential_provider_passed(
        self, credentials, auth_args
    ):
        connection = Mock()
        connection.credential_provider = Mock(spec=StreamingCredentialProvider)

        RegisterReAuthForSingleConnection().listen(
            AfterSingleConnectionInstantiationEvent(
                connection, ClientType.SYNC, threading.RLock()
            )
        )
        connection.credential_provider.on_next.call_args.args[0](credentials)

        connection.send_command.assert_called_once_with("AUTH", *auth_args)
        connection.read_response.assert_called_once()

    async def test_auth_sends_what_the_credential_provider_passed_async(
        self, credentials, auth_args
    ):
        connection = AsyncMock()
        connection.credential_provider = Mock(spec=StreamingCredentialProvider)

        RegisterReAuthForSingleConnection().listen(
            AfterSingleConnectionInstantiationEvent(
                connection, ClientType.ASYNC, asyncio.Lock()
            )
        )
        await connection.credential_provider.on_next.call_args.args[0](credentials)

        connection.send_command.assert_awaited_once_with("AUTH", *auth_args)
        connection.read_response.assert_awaited_once()


@pytest.mark.fixed_client
@pytest.mark.parametrize("credentials, auth_args", RE_AUTH_CREDENTIALS)
class TestRegisterReAuthForPubSub:
    def test_auth_sends_what_the_credential_provider_passed(
        self, credentials, auth_args
    ):
        connection = Mock()
        connection.credential_provider = Mock(spec=StreamingCredentialProvider)
        connection.get_protocol.return_value = 3
        pool = Mock()

        RegisterReAuthForPubSub().listen(
            AfterPubSubConnectionInstantiationEvent(
                connection, pool, ClientType.SYNC, threading.RLock()
            )
        )
        connection.credential_provider.on_next.call_args.args[0](credentials)

        connection.send_command.assert_called_once_with("AUTH", *auth_args)
        connection.read_response.assert_called_once()
        pool.re_auth_callback.assert_called_once_with(credentials)

    async def test_auth_sends_what_the_credential_provider_passed_async(
        self, credentials, auth_args
    ):
        connection = AsyncMock()
        connection.credential_provider = Mock(spec=StreamingCredentialProvider)
        connection.get_protocol = Mock(return_value=3)
        pool = AsyncMock()

        RegisterReAuthForPubSub().listen(
            AfterPubSubConnectionInstantiationEvent(
                connection, pool, ClientType.ASYNC, asyncio.Lock()
            )
        )
        await connection.credential_provider.on_next.call_args.args[0](credentials)

        connection.send_command.assert_awaited_once_with("AUTH", *auth_args)
        connection.read_response.assert_awaited_once()
        pool.re_auth_callback.assert_awaited_once_with(credentials)


class TestReAuthConnectionListener:
    @pytest.fixture(autouse=True)
    def _fresh_rate_limit(self, monkeypatch):
        monkeypatch.setattr(event, "_last_re_auth_failure_warning", float("-inf"))
        monkeypatch.setattr(event, "_suppressed_re_auth_failures", 0)

    def test_failure_is_logged_not_raised(self, caplog):
        """A deferred AUTH runs between commands and must not fail one."""
        connection = Mock()
        connection.re_auth.side_effect = AuthenticationError("rejected")

        with caplog.at_level(logging.WARNING, logger="redis.event"):
            event.ReAuthConnectionListener().listen(
                event.AfterConnectionReleasedEvent(connection)
            )

        connection.re_auth.assert_called_once()
        assert "Deferred re-authentication" in caplog.text

    async def test_async_failure_is_logged_not_raised(self, caplog):
        connection = Mock()
        connection.re_auth = AsyncMock(side_effect=ConnectionError("closed"))

        with caplog.at_level(logging.WARNING, logger="redis.event"):
            await event.AsyncReAuthConnectionListener().listen(
                event.AsyncAfterConnectionReleasedEvent(connection)
            )

        connection.re_auth.assert_awaited_once()
        assert "Deferred re-authentication" in caplog.text

    def test_failures_are_warned_at_most_once_per_interval(self, caplog, monkeypatch):
        """Every connection logs on every retry, which must not flood the log."""
        connection = Mock()
        connection.re_auth.side_effect = AuthenticationError("rejected")
        listener = event.ReAuthConnectionListener()
        caplog.set_level(logging.DEBUG, logger="redis.event")

        for _ in range(3):
            listener.listen(event.AfterConnectionReleasedEvent(connection))

        assert [r.levelno for r in caplog.records] == [
            logging.WARNING,
            logging.DEBUG,
            logging.DEBUG,
        ]

        # The next warning, once the interval has passed, counts the others
        monkeypatch.setattr(
            event,
            "_last_re_auth_failure_warning",
            time.monotonic() - event._RE_AUTH_FAILURE_WARNING_INTERVAL,
        )
        caplog.clear()
        listener.listen(event.AfterConnectionReleasedEvent(connection))

        assert [r.levelno for r in caplog.records] == [logging.WARNING]
        assert "2 failures since the last warning" in caplog.text
