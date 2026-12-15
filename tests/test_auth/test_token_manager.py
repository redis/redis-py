import asyncio
import threading
from datetime import datetime, timezone
from time import monotonic, sleep
from unittest.mock import AsyncMock, Mock

import pytest
from redis.auth.err import RequestTokenErr, TokenRenewalErr
from redis.auth.idp import IdentityProviderInterface
from redis.auth.token import SimpleToken
from redis.auth.token_manager import (
    DEFAULT_REQUEST_TIMEOUT_IN_MS,
    CredentialsListener,
    RetryPolicy,
    TokenManager,
    TokenManagerConfig,
)


@pytest.fixture
def sync_token_manager():
    now = datetime.now(timezone.utc).timestamp() * 1000
    token = SimpleToken("value", now + 60000, now, {"oid": "test"})
    provider = Mock(spec=IdentityProviderInterface)
    provider.request_token.return_value = token
    config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(1, 10))
    manager = TokenManager(provider, config)
    workers = []

    def on_next(token):
        workers.append((asyncio.get_running_loop(), threading.current_thread()))

    listener = CredentialsListener()
    listener.on_next = Mock(side_effect=on_next)
    listener.on_error = Mock()
    try:
        yield manager, listener, workers
    finally:
        manager.stop()
        for loop, thread in workers:
            # Also release resources if a shutdown assertion fails.
            if not loop.is_closed():
                loop.call_soon_threadsafe(loop.stop)
            thread.join(timeout=1)
            if not thread.is_alive() and not loop.is_closed():
                loop.close()


@pytest.mark.fixed_client
class TestTokenManager:
    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    @pytest.mark.parametrize("skip_initial", [False, True])
    async def test_sync_start_with_running_event_loop(self, skip_initial):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = token
        listener = CredentialsListener()
        listener.on_next = Mock()
        listener.on_error = Mock()
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(1, 10))
        mgr = TokenManager(mock_provider, config)
        heartbeat = asyncio.Event()
        asyncio.get_running_loop().call_soon(heartbeat.set)

        try:
            stop = mgr.start(listener, skip_initial=skip_initial)

            assert stop == mgr.stop
            mock_provider.request_token.assert_called_once_with(True)
            if skip_initial:
                listener.on_next.assert_not_called()
            else:
                listener.on_next.assert_called_once_with(token)
            listener.on_error.assert_not_called()
            await asyncio.wait_for(heartbeat.wait(), timeout=1)
        finally:
            mgr.stop()

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("running_loop", [False, True])
    @pytest.mark.parametrize("stop_between_starts", [False, True])
    def test_sync_stop_closes_background_event_loop(
        self, sync_token_manager, running_loop, stop_between_starts
    ):
        manager, listener, workers = sync_token_manager

        def check_stopped(worker):
            loop, thread = worker
            thread.join(timeout=1)
            assert not thread.is_alive()
            assert loop.is_closed()

        def start_and_stop():
            for _ in range(3):
                stop = manager.start(listener)
                if len(workers) > 1:
                    check_stopped(workers[-2])
                if stop_between_starts:
                    stop()
                    stop()
                    check_stopped(workers[-1])
            stop()
            check_stopped(workers[-1])
            listener.on_error.assert_not_called()
            assert len(workers) == 3

        async def run_in_loop():
            start_and_stop()
            heartbeat = asyncio.Event()
            asyncio.get_running_loop().call_soon(heartbeat.set)
            await asyncio.wait_for(heartbeat.wait(), timeout=1)

        if running_loop:
            asyncio.run(run_in_loop())
        else:
            start_and_stop()

    @pytest.mark.timeout(5)
    @pytest.mark.parametrize("callback", ["on_next", "on_error"])
    def test_sync_stop_from_callback(self, sync_token_manager, callback):
        manager, listener, workers = sync_token_manager
        capture_worker = listener.on_next.side_effect

        def stop_from_callback(value):
            capture_worker(value)
            manager.stop()

        getattr(listener, callback).side_effect = stop_from_callback
        if callback == "on_error":
            listener.on_next.side_effect = ValueError("callback failed")

        stop = manager.start(listener)
        loop, thread = workers[0]
        thread.join(timeout=1)
        assert not thread.is_alive()
        assert loop.is_closed()
        getattr(listener, callback).assert_called_once()
        stop()

    @pytest.mark.timeout(15)
    def test_sync_stop_releases_pending_start(self, sync_token_manager, monkeypatch):
        manager, listener, workers = sync_token_manager
        release_loop = threading.Event()
        init_waiting = threading.Event()
        waiting_events = []
        results = []
        errors = []
        loop = asyncio.new_event_loop()

        def block_loop():
            workers.append((loop, threading.current_thread()))
            release_loop.wait(timeout=5)

        def start_manager():
            try:
                results.append(manager.start(listener))
            except BaseException as error:
                errors.append(error)

        starter = threading.Thread(target=start_manager, daemon=True)
        original_wait = threading.Event.wait

        def wait(event, timeout=None):
            if (
                threading.current_thread() is starter
                and manager._init_timer is not None
            ):
                waiting_events.append(event)
                init_waiting.set()
            return original_wait(event, timeout)

        loop.call_soon(block_loop)
        monkeypatch.setattr(asyncio, "new_event_loop", lambda: loop)
        monkeypatch.setattr(threading.Event, "wait", wait)
        try:
            starter.start()
            assert init_waiting.wait(timeout=5)
            manager.stop()
            release_loop.set()
            starter.join(timeout=5)
            assert not starter.is_alive()
            assert not errors
            assert results == [manager.stop]
            listener.on_next.assert_not_called()
            listener.on_error.assert_not_called()
            worker = workers[0][1]
            worker.join(timeout=1)
            assert not worker.is_alive()
            assert loop.is_closed()
        finally:
            release_loop.set()
            for event in waiting_events:
                event.set()
            starter.join(timeout=1)

    @pytest.mark.timeout(15)
    @pytest.mark.parametrize("skip_initial", [False, True])
    def test_sync_stop_before_initial_scheduling(
        self, sync_token_manager, monkeypatch, skip_initial
    ):
        manager, listener, workers = sync_token_manager
        scheduling = threading.Event()
        resume_start = threading.Event()
        worker_ready = threading.Event()
        results = []
        errors = []
        loop = asyncio.new_event_loop()

        def record_worker():
            workers.append((loop, threading.current_thread()))
            worker_ready.set()

        def start_manager():
            try:
                results.append(manager.start(listener, skip_initial=skip_initial))
            except BaseException as error:
                errors.append(error)

        starter = threading.Thread(target=start_manager, daemon=True)
        original_schedule = loop.call_soon_threadsafe

        def pause_scheduling(callback, *args, **kwargs):
            if threading.current_thread() is starter:
                scheduling.set()
                assert resume_start.wait(timeout=5)
            return original_schedule(callback, *args, **kwargs)

        loop.call_soon(record_worker)
        monkeypatch.setattr(asyncio, "new_event_loop", lambda: loop)
        monkeypatch.setattr(loop, "call_soon_threadsafe", pause_scheduling)
        try:
            starter.start()
            assert scheduling.wait(timeout=5)
            assert manager._init_timer is None
            manager.stop()
            assert worker_ready.wait(timeout=5)
            worker = workers[0][1]
            worker.join(timeout=5)
            assert not worker.is_alive()
            assert loop.is_closed()

            resume_start.set()
            starter.join(timeout=5)
            assert not starter.is_alive()
            assert not errors
            assert results == [manager.stop]
            manager._idp.request_token.assert_not_called()
            listener.on_next.assert_not_called()
            listener.on_error.assert_not_called()
        finally:
            resume_start.set()
            manager.stop()
            starter.join(timeout=1)

    @pytest.mark.timeout(5)
    def test_sync_start_preserves_initial_scheduling_error(
        self, sync_token_manager, monkeypatch
    ):
        manager, listener, workers = sync_token_manager
        loop = asyncio.new_event_loop()
        original_schedule = loop.call_soon_threadsafe
        error = RuntimeError("initial scheduling failed")

        def fail_scheduling(callback, *args, **kwargs):
            if callback == loop.stop:
                return original_schedule(callback, *args, **kwargs)
            raise error

        def record_worker():
            workers.append((loop, threading.current_thread()))

        loop.call_soon(record_worker)
        monkeypatch.setattr(asyncio, "new_event_loop", lambda: loop)
        monkeypatch.setattr(loop, "call_soon_threadsafe", fail_scheduling)
        with pytest.raises(RuntimeError) as exc:
            manager.start(listener)

        assert exc.value is error
        assert not loop.is_closed()
        manager._idp.request_token.assert_not_called()
        listener.on_next.assert_not_called()
        listener.on_error.assert_not_called()

    def test_sync_start_closes_loop_on_thread_start_failure(
        self, sync_token_manager, monkeypatch
    ):
        manager, listener, workers = sync_token_manager
        loop = asyncio.new_event_loop()
        monkeypatch.setattr(asyncio, "new_event_loop", lambda: loop)
        monkeypatch.setattr(
            threading.Thread, "start", Mock(side_effect=RuntimeError("no threads"))
        )

        try:
            with pytest.raises(RuntimeError, match="no threads"):
                manager.start(listener)
            assert loop.is_closed()
            assert not workers
        finally:
            loop.close()

    @pytest.mark.asyncio
    async def test_async_stop_preserves_callers_loop(self, sync_token_manager):
        manager, listener, workers = sync_token_manager
        listener.on_next = AsyncMock()
        listener.on_error = AsyncMock()
        loop = asyncio.get_running_loop()

        stop = await manager.start_async(listener, block_for_initial=True)
        stop()
        heartbeat = asyncio.Event()
        loop.call_soon(heartbeat.set)
        await asyncio.wait_for(heartbeat.wait(), timeout=1)

        assert not workers
        assert loop.is_running()
        assert not loop.is_closed()
        listener.on_next.assert_awaited_once()
        listener.on_error.assert_not_called()

    @pytest.mark.parametrize(
        "exp_refresh_ratio",
        [
            0.9,
            0.28,
        ],
        ids=[
            "Refresh ratio = 0.9",
            "Refresh ratio = 0.28",
        ],
    )
    def test_success_token_renewal(self, exp_refresh_ratio):
        tokens = []
        errors = []

        # Use a function to generate fresh tokens at request time
        # to avoid timing issues on slow CI runners
        def generate_token():
            now = datetime.now(timezone.utc).timestamp() * 1000
            return SimpleToken("value", now + 10000, now, {"oid": "test"})

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = (
            lambda *args, **kwargs: generate_token()
        )

        def on_next(token):
            nonlocal tokens
            tokens.append(token)

        def on_error(err):
            nonlocal errors
            errors.append(err)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(exp_refresh_ratio, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)

        assert len(errors) == 0, f"Unexpected errors: {errors}"
        assert len(tokens) > 0

    @pytest.mark.parametrize(
        "exp_refresh_ratio",
        [
            (0.9),
            (0.28),
        ],
        ids=[
            "Refresh ratio = 0.9",
            "Refresh ratio = 0.28",
        ],
    )
    @pytest.mark.asyncio
    async def test_async_success_token_renewal(self, exp_refresh_ratio):
        tokens = []
        errors = []

        # Use a function to generate fresh tokens at request time
        # to avoid timing issues on slow CI runners
        def generate_token():
            now = datetime.now(timezone.utc).timestamp() * 1000
            return SimpleToken("value", now + 10000, now, {"oid": "test"})

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = (
            lambda *args, **kwargs: generate_token()
        )

        async def on_next(token):
            nonlocal tokens
            tokens.append(token)

        async def on_error(err):
            nonlocal errors
            errors.append(err)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(exp_refresh_ratio, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)

        assert len(errors) == 0, f"Unexpected errors: {errors}"
        assert len(tokens) > 0

    @pytest.mark.parametrize(
        "block_for_initial,tokens_acquired",
        [
            (True, 1),
            (False, 0),
        ],
        ids=[
            "Block for initial, callback will triggered once",
            "Non blocked, callback wont be triggered",
        ],
    )
    @pytest.mark.asyncio
    async def test_async_request_token_blocking_behaviour(
        self, block_for_initial, tokens_acquired
    ):
        tokens = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) + 100,
            (datetime.now(timezone.utc).timestamp() * 1000),
            {"oid": "test"},
        )

        async def on_next(token):
            nonlocal tokens
            sleep(0.1)
            tokens.append(token)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=block_for_initial)

        assert len(tokens) == tokens_acquired

    def test_token_renewal_with_skip_initial(self):
        tokens = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            SimpleToken(
                "value",
                (datetime.now(timezone.utc).timestamp() * 1000) + 1000,
                (datetime.now(timezone.utc).timestamp() * 1000),
                {"oid": "test"},
            ),
            SimpleToken(
                "value",
                (datetime.now(timezone.utc).timestamp() * 1000) + 1500,
                (datetime.now(timezone.utc).timestamp() * 1000),
                {"oid": "test"},
            ),
        ]

        def on_next(token):
            nonlocal tokens
            tokens.append(token)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next

        retry_policy = RetryPolicy(3, 10)
        config = TokenManagerConfig(0.5, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener, skip_initial=True)
        assert len(tokens) == 0

        # the renewal is due at ~0.5 s; poll so a stalled runner gets more time
        deadline = monotonic() + 3
        while not tokens and monotonic() < deadline:
            sleep(0.01)

        assert len(tokens) > 0

    @pytest.mark.asyncio
    async def test_async_token_renewal_with_skip_initial(self):
        tokens = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            SimpleToken(
                "value",
                (datetime.now(timezone.utc).timestamp() * 1000) + 1000,
                (datetime.now(timezone.utc).timestamp() * 1000),
                {"oid": "test"},
            ),
            SimpleToken(
                "value",
                (datetime.now(timezone.utc).timestamp() * 1000) + 1200,
                (datetime.now(timezone.utc).timestamp() * 1000),
                {"oid": "test"},
            ),
            SimpleToken(
                "value",
                (datetime.now(timezone.utc).timestamp() * 1000) + 1400,
                (datetime.now(timezone.utc).timestamp() * 1000),
                {"oid": "test"},
            ),
        ]

        async def on_next(token):
            nonlocal tokens
            tokens.append(token)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next

        retry_policy = RetryPolicy(3, 10)
        config = TokenManagerConfig(0.5, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, skip_initial=True)
        assert len(tokens) == 0

        # the renewal is due at ~0.5 s; poll so a stalled runner gets more time
        deadline = monotonic() + 3
        while not tokens and monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert len(tokens) > 0

    def test_success_token_renewal_with_retry(self):
        tokens = []
        errors = []
        call_count = [0]

        # Use a function to generate fresh tokens at request time
        # to avoid timing issues on slow CI runners
        def request_token_side_effect(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] <= 2:
                raise RequestTokenErr("Simulated failure")
            now = datetime.now(timezone.utc).timestamp() * 1000
            return SimpleToken("value", now + 10000, now, {"oid": "test"})

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token_side_effect

        def on_next(token):
            nonlocal tokens
            tokens.append(token)

        def on_error(err):
            nonlocal errors
            errors.append(err)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(3, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)

        assert len(errors) == 0, f"Unexpected errors: {errors}"
        assert mock_provider.request_token.call_count > 0
        assert len(tokens) > 0

    @pytest.mark.asyncio
    async def test_async_success_token_renewal_with_retry(self):
        tokens = []
        errors = []
        call_count = [0]

        # Use a function to generate fresh tokens at request time
        # to avoid timing issues on slow CI runners
        def request_token_side_effect(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] <= 2:
                raise RequestTokenErr("Simulated failure")
            now = datetime.now(timezone.utc).timestamp() * 1000
            return SimpleToken("value", now + 10000, now, {"oid": "test"})

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token_side_effect

        async def on_next(token):
            nonlocal tokens
            tokens.append(token)

        async def on_error(err):
            nonlocal errors
            errors.append(err)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(3, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)

        assert len(errors) == 0, f"Unexpected errors: {errors}"
        assert mock_provider.request_token.call_count > 0
        assert len(tokens) > 0

    def test_no_token_renewal_on_process_complete(self):
        tokens = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) + 1000,
            (datetime.now(timezone.utc).timestamp() * 1000),
            {"oid": "test"},
        )

        def on_next(token):
            nonlocal tokens
            tokens.append(token)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(0.9, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)
        # the next renewal is due at ~0.9 s; give an early one a chance to show
        sleep(0.2)

        assert len(tokens) == 1

    @pytest.mark.asyncio
    async def test_async_no_token_renewal_on_process_complete(self):
        tokens = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) + 1000,
            (datetime.now(timezone.utc).timestamp() * 1000),
            {"oid": "test"},
        )

        async def on_next(token):
            nonlocal tokens
            tokens.append(token)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(0.9, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)
        # the next renewal is due at ~0.9 s; give an early one a chance to show
        await asyncio.sleep(0.2)

        assert len(tokens) == 1

    def test_failed_token_renewal_with_retry(self):
        tokens = []
        exceptions = []

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            RequestTokenErr,
            RequestTokenErr,
            RequestTokenErr,
            RequestTokenErr,
        ]

        def on_next(token):
            nonlocal tokens
            tokens.append(token)

        def on_error(exception):
            nonlocal exceptions
            exceptions.append(exception)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(3, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)

        assert mock_provider.request_token.call_count == 4
        assert len(tokens) == 0
        assert len(exceptions) == 1

    @pytest.mark.asyncio
    async def test_async_failed_token_renewal_with_retry(self):
        tokens = []
        exceptions = []

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            RequestTokenErr,
            RequestTokenErr,
            RequestTokenErr,
            RequestTokenErr,
        ]

        async def on_next(token):
            nonlocal tokens
            tokens.append(token)

        async def on_error(exception):
            nonlocal exceptions
            exceptions.append(exception)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(3, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)

        assert mock_provider.request_token.call_count == 4
        assert len(tokens) == 0
        assert len(exceptions) == 1

    def test_failed_renewal_on_expired_token(self):
        errors = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) - 100,
            (datetime.now(timezone.utc).timestamp() * 1000) - 1000,
            {"oid": "test"},
        )

        def on_error(error: TokenRenewalErr):
            nonlocal errors
            errors.append(error)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)

        assert len(errors) == 1
        assert isinstance(errors[0], TokenRenewalErr)
        assert str(errors[0]) == "Requested token is expired"

    @pytest.mark.asyncio
    async def test_async_failed_renewal_on_expired_token(self):
        errors = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) - 100,
            (datetime.now(timezone.utc).timestamp() * 1000) - 1000,
            {"oid": "test"},
        )

        async def on_error(error: TokenRenewalErr):
            nonlocal errors
            errors.append(error)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)

        assert len(errors) == 1
        assert isinstance(errors[0], TokenRenewalErr)
        assert str(errors[0]) == "Requested token is expired"

    def test_failed_renewal_on_callback_error(self):
        errors = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) + 1000,
            (datetime.now(timezone.utc).timestamp() * 1000),
            {"oid": "test"},
        )

        def on_next(token):
            raise Exception("Some exception")

        def on_error(error):
            nonlocal errors
            errors.append(error)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)

        assert len(errors) == 1
        assert isinstance(errors[0], TokenRenewalErr)
        assert str(errors[0]) == "Some exception"

    def test_renewal_continues_after_callback_error(self):
        errors = []
        renewed = threading.Event()

        def generate_token(ttl):
            now = datetime.now(timezone.utc).timestamp() * 1000
            return SimpleToken("value", now + ttl, now, {"oid": "test"})

        ttls = iter([100, 60000])
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = (
            lambda *args, **kwargs: generate_token(next(ttls))
        )

        def on_next(token):
            raise Exception("Some exception")

        def on_error(error):
            nonlocal errors
            errors.append(error)
            if len(errors) == 2:
                renewed.set()

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(0.9, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        mgr.start(mock_listener)
        try:
            assert renewed.wait(timeout=5)
        finally:
            mgr.stop()

        assert mock_provider.request_token.call_count == 2
        assert all(isinstance(error, TokenRenewalErr) for error in errors)

    @pytest.mark.asyncio
    async def test_async_failed_renewal_on_callback_error(self):
        errors = []
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value",
            (datetime.now(timezone.utc).timestamp() * 1000) + 1000,
            (datetime.now(timezone.utc).timestamp() * 1000),
            {"oid": "test"},
        )

        async def on_next(token):
            raise Exception("Some exception")

        async def on_error(error):
            nonlocal errors
            errors.append(error)

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(1, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)

        assert len(errors) == 1
        assert isinstance(errors[0], TokenRenewalErr)
        assert str(errors[0]) == "Some exception"

    @pytest.mark.asyncio
    async def test_async_renewal_continues_after_callback_error(self):
        errors = []
        renewed = asyncio.Event()

        def generate_token(ttl):
            now = datetime.now(timezone.utc).timestamp() * 1000
            return SimpleToken("value", now + ttl, now, {"oid": "test"})

        ttls = iter([100, 60000])
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = (
            lambda *args, **kwargs: generate_token(next(ttls))
        )

        async def on_next(token):
            raise Exception("Some exception")

        async def on_error(error):
            nonlocal errors
            errors.append(error)
            if len(errors) == 2:
                renewed.set()

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = on_error

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(0.9, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)
        await asyncio.wait_for(renewed.wait(), timeout=5)
        mgr.stop()

        assert mock_provider.request_token.call_count == 2
        assert all(isinstance(error, TokenRenewalErr) for error in errors)

    @pytest.mark.asyncio
    async def test_async_stop_cancels_renewal_after_callback_error(self):
        now = datetime.now(timezone.utc).timestamp() * 1000
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value", now + 60000, now, {"oid": "test"}
        )

        async def on_next(token):
            raise Exception("Some exception")

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = AsyncMock()

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(0.9, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)
        mgr.stop()

        mock_listener.on_error.assert_awaited_once()
        assert mgr._next_timer.cancelled()

    @pytest.mark.asyncio
    async def test_async_renewal_is_scheduled_after_callback(self):
        timers = []
        now = datetime.now(timezone.utc).timestamp() * 1000
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.return_value = SimpleToken(
            "value", now + 60000, now, {"oid": "test"}
        )

        async def on_next(token):
            timers.append(mgr._next_timer)
            raise Exception("Some exception")

        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = on_next
        mock_listener.on_error = AsyncMock()

        retry_policy = RetryPolicy(1, 10)
        config = TokenManagerConfig(0.9, 0, 1000, retry_policy)
        mgr = TokenManager(mock_provider, config)
        await mgr.start_async(mock_listener, block_for_initial=True)
        mgr.stop()

        assert timers == [None]
        assert mgr._next_timer is not None

    def test_acquire_token_resets_retry_budget_after_failure(self):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            RequestTokenErr("fail 1"),
            RequestTokenErr("fail 2"),
            RequestTokenErr("fail 3"),
            RequestTokenErr("transient 1"),
            RequestTokenErr("transient 2"),
            token,
        ]
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(2, 0))
        mgr = TokenManager(mock_provider, config)

        with pytest.raises(RequestTokenErr, match="fail 3"):
            mgr.acquire_token()
        assert mock_provider.request_token.call_count == 3

        res = mgr.acquire_token(force_refresh=True)
        assert res.get_token() is token
        assert mock_provider.request_token.call_count == 6
        assert mock_provider.request_token.call_args.args == (True,)

    @pytest.mark.asyncio
    async def test_async_acquire_token_resets_retry_budget_after_failure(self):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            RequestTokenErr("fail 1"),
            RequestTokenErr("fail 2"),
            RequestTokenErr("fail 3"),
            RequestTokenErr("transient 1"),
            RequestTokenErr("transient 2"),
            token,
        ]
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(2, 0))
        mgr = TokenManager(mock_provider, config)

        with pytest.raises(RequestTokenErr, match="fail 3"):
            await mgr.acquire_token_async()
        assert mock_provider.request_token.call_count == 3

        res = await mgr.acquire_token_async(force_refresh=True)
        assert res.get_token() is token
        assert mock_provider.request_token.call_count == 6
        assert mock_provider.request_token.call_args.args == (True,)

    def test_acquire_token_non_retryable_error_does_not_leak_retry_count(self):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            RequestTokenErr("transient"),
            RuntimeError("unexpected"),
            RequestTokenErr("retry 1"),
            RequestTokenErr("retry 2"),
            token,
        ]
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(2, 0))
        mgr = TokenManager(mock_provider, config)

        with pytest.raises(RuntimeError, match="unexpected"):
            mgr.acquire_token()
        assert mock_provider.request_token.call_count == 2

        res = mgr.acquire_token()
        assert res.get_token() is token
        assert mock_provider.request_token.call_count == 5

    @pytest.mark.asyncio
    async def test_async_acquire_token_cancellation_does_not_leak_retry_count(
        self, monkeypatch
    ):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = [
            RequestTokenErr("before cancel"),
            RequestTokenErr("retry 1"),
            RequestTokenErr("retry 2"),
            token,
        ]
        real_sleep = asyncio.sleep
        sleep_calls = 0

        async def cancel_first_sleep(delay):
            nonlocal sleep_calls
            sleep_calls += 1
            if sleep_calls == 1:
                raise asyncio.CancelledError()
            await real_sleep(0)

        monkeypatch.setattr(
            "redis.auth.token_manager.asyncio.sleep", cancel_first_sleep
        )
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(2, 0))
        mgr = TokenManager(mock_provider, config)

        with pytest.raises(asyncio.CancelledError):
            await mgr.acquire_token_async()
        assert mock_provider.request_token.call_count == 1

        res = await mgr.acquire_token_async()
        assert res.get_token() is token
        assert mock_provider.request_token.call_count == 4

    @pytest.mark.asyncio
    async def test_async_concurrent_acquire_token_uses_independent_retry_budgets(self):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        lock = threading.Lock()
        # Requests run in worker threads, so each failing round waits for both
        # tasks. Thus neither task can use up the errors of the other.
        round_barrier = threading.Barrier(2, timeout=5)
        calls = 0

        def request_token(_force_refresh=False):
            nonlocal calls
            with lock:
                calls += 1
                call = calls
            if call <= 4:
                round_barrier.wait()
                raise RequestTokenErr(f"attempt {call}")
            return token

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(2, 0))
        mgr = TokenManager(mock_provider, config)

        res1, res2 = await asyncio.gather(
            mgr.acquire_token_async(),
            mgr.acquire_token_async(),
        )
        assert res1.get_token() is token
        assert res2.get_token() is token
        assert mock_provider.request_token.call_count == 6

    @pytest.mark.timeout(5)
    def test_sync_concurrent_acquire_token_uses_independent_retry_budgets(
        self, monkeypatch
    ):
        now = datetime.now(timezone.utc).timestamp() * 1000
        token = SimpleToken("value", now + 60000, now, {"oid": "test"})
        lock = threading.Lock()
        attempts_by_thread: dict[int, int] = {}

        def request_token(_force_refresh=False):
            tid = threading.get_ident()
            with lock:
                attempts_by_thread[tid] = attempts_by_thread.get(tid, 0) + 1
                attempt = attempts_by_thread[tid]
            if attempt <= 2:
                raise RequestTokenErr(f"thread {tid} attempt {attempt}")
            return token

        first_round_barrier = threading.Barrier(2, timeout=5)
        sleep_calls = 0

        def barrier_first_sleep(_delay):
            nonlocal sleep_calls
            with lock:
                sleep_calls += 1
                sync_now = sleep_calls <= 2
            if sync_now:
                first_round_barrier.wait()

        monkeypatch.setattr("redis.auth.token_manager.sleep", barrier_first_sleep)
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(0.9, 0, 1000, RetryPolicy(2, 0))
        mgr = TokenManager(mock_provider, config)

        results = []
        errors = []

        def worker():
            try:
                results.append(mgr.acquire_token())
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
            assert not thread.is_alive()

        assert not errors
        assert len(results) == 2
        assert all(res.get_token() is token for res in results)
        assert mock_provider.request_token.call_count == 6


def _valid_token():
    now = datetime.now(timezone.utc).timestamp() * 1000
    return SimpleToken("value", now + 60000, now, {"oid": "test"})


async def _heartbeat(ticks, stop):
    while not stop.is_set():
        ticks.append(monotonic())
        await asyncio.sleep(0.01)


@pytest.mark.fixed_client
class TestTokenManagerRequestTimeout:
    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    async def test_async_hung_request_times_out_on_each_attempt(self):
        release = threading.Event()
        loop_thread = threading.get_ident()
        request_threads = []

        def request_token(_force_refresh=False):
            request_threads.append(threading.get_ident())
            release.wait(5)
            return _valid_token()

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(2, 0), request_timeout_in_ms=50
        )
        mgr = TokenManager(mock_provider, config)

        ticks = []
        stop = asyncio.Event()
        heartbeat = asyncio.create_task(_heartbeat(ticks, stop))
        try:
            started = monotonic()
            with pytest.raises(RequestTokenErr) as exc_info:
                await mgr.acquire_token_async()
            elapsed = monotonic() - started
        finally:
            release.set()
            stop.set()
            await heartbeat

        assert isinstance(exc_info.value.__cause__, TimeoutError)
        assert "timed out after 50 ms" in str(exc_info.value)
        # Each attempt starts a new request: 1 attempt + 2 retries.
        assert mock_provider.request_token.call_count == 3
        assert loop_thread not in request_threads
        # On time: the deadline of each attempt plus 100 milliseconds.
        assert elapsed < 3 * (0.05 + 0.1)
        # The event loop stayed responsive during the wait.
        assert len(ticks) >= 5

    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    async def test_async_timed_out_attempt_is_retried(self):
        release = threading.Event()
        token = _valid_token()
        calls = 0

        def request_token(_force_refresh=False):
            nonlocal calls
            calls += 1
            if calls == 1:
                release.wait(5)
            return token

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(1, 0), request_timeout_in_ms=50
        )
        mgr = TokenManager(mock_provider, config)

        try:
            res = await mgr.acquire_token_async()
        finally:
            release.set()

        assert res.get_token() is token
        assert mock_provider.request_token.call_count == 2

    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    async def test_async_provider_timeout_error_is_not_a_deadline(self):
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = TimeoutError("provider")
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(2, 0), request_timeout_in_ms=1000
        )
        mgr = TokenManager(mock_provider, config)

        with pytest.raises(TimeoutError, match="provider"):
            await mgr.acquire_token_async()
        assert mock_provider.request_token.call_count == 1

    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    async def test_async_no_deadline(self):
        token = _valid_token()

        def request_token(_force_refresh=False):
            sleep(0.2)
            return token

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(0, 0), request_timeout_in_ms=None
        )
        mgr = TokenManager(mock_provider, config)

        res = await mgr.acquire_token_async()
        assert res.get_token() is token
        assert config.get_request_timeout_in_ms() is None

    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    async def test_async_default_deadline(self, monkeypatch):
        release = threading.Event()

        def request_token(_force_refresh=False):
            release.wait(5)
            return _valid_token()

        monkeypatch.setattr(
            "redis.auth.token_manager.DEFAULT_REQUEST_TIMEOUT_IN_MS", 50
        )
        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(0.9, 0, retry_policy=RetryPolicy(0, 0))
        mgr = TokenManager(mock_provider, config)

        try:
            with pytest.raises(RequestTokenErr, match="timed out after 50 ms"):
                await mgr.acquire_token_async()
        finally:
            release.set()

    def test_default_request_timeout_is_30_seconds(self):
        assert DEFAULT_REQUEST_TIMEOUT_IN_MS == 30000
        config = TokenManagerConfig(0.9, 0, retry_policy=RetryPolicy(0, 0))
        assert config.get_request_timeout_in_ms() == DEFAULT_REQUEST_TIMEOUT_IN_MS

    @pytest.mark.parametrize(
        "value, expected",
        [
            (None, None),
            (0, DEFAULT_REQUEST_TIMEOUT_IN_MS),
            (-1, DEFAULT_REQUEST_TIMEOUT_IN_MS),
            (-0.5, DEFAULT_REQUEST_TIMEOUT_IN_MS),
            (250, 250),
            (0.5, 0.5),
        ],
    )
    def test_request_timeout_values(self, value, expected):
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(0, 0), request_timeout_in_ms=value
        )
        assert config.get_request_timeout_in_ms() == expected

    @pytest.mark.asyncio
    @pytest.mark.timeout(5)
    async def test_async_renewal_with_hung_request_keeps_loop_responsive(self):
        release = threading.Event()

        def request_token(_force_refresh=False):
            release.wait(5)
            return _valid_token()

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        mock_listener = Mock(spec=CredentialsListener)
        mock_listener.on_next = AsyncMock()
        mock_listener.on_error = AsyncMock()
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(0, 0), request_timeout_in_ms=50
        )
        mgr = TokenManager(mock_provider, config)

        ticks = []
        stop = asyncio.Event()
        heartbeat = asyncio.create_task(_heartbeat(ticks, stop))
        try:
            await mgr.start_async(mock_listener, block_for_initial=True)
        finally:
            release.set()
            stop.set()
            await heartbeat
            mgr.stop()

        mock_listener.on_next.assert_not_called()
        mock_listener.on_error.assert_awaited_once()
        error = mock_listener.on_error.await_args.args[0]
        assert isinstance(error, RequestTokenErr)
        assert isinstance(error.__cause__, TimeoutError)
        assert len(ticks) >= 2

    @pytest.mark.timeout(5)
    def test_sync_acquire_token_does_not_apply_deadline(self):
        token = _valid_token()

        def request_token(_force_refresh=False):
            sleep(0.2)
            return token

        mock_provider = Mock(spec=IdentityProviderInterface)
        mock_provider.request_token.side_effect = request_token
        config = TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(0, 0), request_timeout_in_ms=50
        )
        mgr = TokenManager(mock_provider, config)

        assert mgr.acquire_token().get_token() is token
        assert mock_provider.request_token.call_count == 1


class TestTokenManagerConfigDeprecation:
    def test_positional_deprecated_timeout_warns(self):
        with pytest.warns(
            DeprecationWarning, match="token_request_execution_timeout_in_ms"
        ):
            config = TokenManagerConfig(0.9, 0, 100, RetryPolicy(1, 10))
        assert config.get_retry_policy().get_max_attempts() == 1
        assert config.get_request_timeout_in_ms() == DEFAULT_REQUEST_TIMEOUT_IN_MS

    def test_keyword_deprecated_timeout_warns(self):
        with pytest.warns(
            DeprecationWarning, match="token_request_execution_timeout_in_ms"
        ):
            TokenManagerConfig(
                0.9,
                0,
                token_request_execution_timeout_in_ms=100,
                retry_policy=RetryPolicy(1, 10),
            )

    def test_deprecated_timeout_is_not_enforced(self):
        with pytest.warns(DeprecationWarning):
            config = TokenManagerConfig(0.9, 0, 100, RetryPolicy(1, 10))
        # The default applies, not the deprecated value.
        assert config.get_request_timeout_in_ms() == DEFAULT_REQUEST_TIMEOUT_IN_MS

    def test_without_deprecated_timeout_does_not_warn(self, recwarn):
        TokenManagerConfig(
            0.9, 0, retry_policy=RetryPolicy(1, 10), request_timeout_in_ms=100
        )
        assert not [w for w in recwarn if w.category is DeprecationWarning]

    def test_deprecated_getter_warns(self):
        config = TokenManagerConfig(0.9, 0, retry_policy=RetryPolicy(1, 10))
        with pytest.warns(
            DeprecationWarning, match="get_token_request_execution_timeout_in_ms"
        ):
            assert config.get_token_request_execution_timeout_in_ms() is None

        with pytest.warns(DeprecationWarning):
            config = TokenManagerConfig(0.9, 0, 100, RetryPolicy(1, 10))
        with pytest.warns(DeprecationWarning):
            assert config.get_token_request_execution_timeout_in_ms() == 100

    def test_missing_retry_policy_raises(self):
        with pytest.raises(TypeError, match="retry_policy"):
            TokenManagerConfig(0.9, 0)
