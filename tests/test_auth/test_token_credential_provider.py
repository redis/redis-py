import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, Mock

import pytest
import redis
import redis.asyncio
from redis.asyncio.retry import Retry as AsyncRetry
from redis.auth.err import InvalidTokenSchemaErr, RequestTokenErr
from redis.auth.idp import IdentityProviderInterface
from redis.auth.token import SimpleToken
from redis.auth.token_credential_provider import (
    TokenCredentialProvider,
    claim_credentials_mapper,
)
from redis.auth.token_manager import RetryPolicy, TokenManager, TokenManagerConfig
from redis.backoff import NoBackoff
from redis.credentials import StreamingCredentialProvider
from redis.retry import Retry

LONG_TTL_MS = 3600000
# Renewed after 50 ms with the refresh ratio below
SHORT_TTL_MS = 1000
REFRESH_RATIO = 0.05


class FakeIdentityProvider(IdentityProviderInterface):
    """
    Returns the token ``token-<n>`` for the n-th request.

    Args:
        ttls_ms: Lifetime of the token of each request. The last one applies
            to every request after it.
        errors: Error to raise instead, by request number.
        claims: Claims of every token.
        delay: Seconds each request takes.
    """

    def __init__(self, ttls_ms=(LONG_TTL_MS,), errors=None, claims=None, delay=0):
        self.ttls_ms = ttls_ms
        self.errors = errors or {}
        self.claims = {"sub": "user"} if claims is None else claims
        self.delay = delay
        # force_refresh of every request, in order
        self.requests = []
        self._lock = threading.Lock()

    def request_token(self, force_refresh=False):
        with self._lock:
            self.requests.append(force_refresh)
            number = len(self.requests)
        if self.delay:
            time.sleep(self.delay)
        if number in self.errors:
            raise self.errors[number]
        ttl_ms = self.ttls_ms[min(number, len(self.ttls_ms)) - 1]
        now = time.time() * 1000
        return SimpleToken(f"token-{number}", now + ttl_ms, now, self.claims)


@pytest.fixture
def make_provider():
    providers = []

    def make(
        identity_provider,
        credentials_mapper=claim_credentials_mapper("sub"),
        retry_policy=RetryPolicy(0, 0),
    ):
        provider = TokenCredentialProvider(
            identity_provider,
            TokenManagerConfig(REFRESH_RATIO, 0, 1000, retry_policy),
            credentials_mapper,
        )
        providers.append(provider)
        return provider

    yield make
    for provider in providers:
        provider.stop()


def wait_until(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        time.sleep(0.005)


async def wait_until_async(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        await asyncio.sleep(0.005)


def delay_renewal_retries(monkeypatch):
    """Schedule the retry after a failed renewal round too late to run in a test."""
    monkeypatch.setattr(TokenManager, "_renewal_retry_delay", lambda self: 60)


def speed_up_renewal_retries(monkeypatch):
    """Make the backoff after a failed renewal round short enough for a test."""
    monkeypatch.setattr("redis.auth.token_manager._RENEWAL_RETRY_BASE_DELAY_S", 0.001)


@pytest.mark.fixed_client
class TestClaimCredentialsMapper:
    def test_username_is_the_claim(self):
        token = SimpleToken("value", -1, 0, {"sub": "user", "oid": "other"})

        assert claim_credentials_mapper("sub")(token) == ("user", "value")
        assert claim_credentials_mapper("oid")(token) == ("other", "value")

    @pytest.mark.parametrize("claims", [{}, {"sub": None}, {"sub": ""}])
    def test_token_without_the_claim_is_refused(self, claims):
        token = SimpleToken("value", -1, 0, claims)

        with pytest.raises(InvalidTokenSchemaErr, match="sub"):
            claim_credentials_mapper("sub")(token)


@pytest.mark.fixed_client
class TestTokenCredentialProvider:
    def test_is_a_streaming_credential_provider(self, make_provider):
        provider = make_provider(FakeIdentityProvider())

        assert isinstance(provider, StreamingCredentialProvider)
        assert not provider.is_streaming()

        provider.get_credentials()

        assert provider.is_streaming()

    @pytest.mark.parametrize(
        "credentials_mapper, credentials",
        [
            pytest.param(
                claim_credentials_mapper("sub"), ("user", "token-1"), id="claim"
            ),
            pytest.param(
                lambda token: ("fixed", token.get_value()),
                ("fixed", "token-1"),
                id="own username",
            ),
            pytest.param(
                lambda token: (token.get_value(),), ("token-1",), id="no username"
            ),
        ],
    )
    def test_mapper_decides_the_credentials(
        self, make_provider, credentials_mapper, credentials
    ):
        provider = make_provider(FakeIdentityProvider(), credentials_mapper)

        assert provider.get_credentials() == credentials

    @pytest.mark.asyncio
    async def test_mapper_decides_the_credentials_async(self, make_provider):
        provider = make_provider(
            FakeIdentityProvider(), lambda token: (token.get_value(),)
        )

        assert await provider.get_credentials_async() == ("token-1",)

    def test_token_without_the_claim_fails_the_login(self, make_provider):
        provider = make_provider(FakeIdentityProvider(claims={"oid": "user"}))

        with pytest.raises(InvalidTokenSchemaErr, match="sub"):
            provider.get_credentials()

    def test_current_token_is_kept_between_calls(self, make_provider):
        identity_provider = FakeIdentityProvider()
        provider = make_provider(identity_provider)

        credentials = [provider.get_credentials() for _ in range(3)]

        assert credentials == [("user", "token-1")] * 3
        # The second request is the one the token manager makes when it starts
        assert identity_provider.requests == [True, True]

    @pytest.mark.asyncio
    async def test_current_token_is_kept_between_calls_async(self, make_provider):
        identity_provider = FakeIdentityProvider()
        provider = make_provider(identity_provider)

        credentials = [await provider.get_credentials_async() for _ in range(3)]
        await wait_until_async(lambda: len(identity_provider.requests) == 2)

        assert credentials == [("user", "token-1")] * 3
        # The second request is the one the token manager makes when it starts
        assert identity_provider.requests == [True, True]

    @pytest.mark.timeout(10)
    def test_concurrent_first_calls_request_one_token(self, make_provider):
        identity_provider = FakeIdentityProvider(delay=0.05)
        provider = make_provider(identity_provider)

        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = [executor.submit(provider.get_credentials) for _ in range(8)]
            credentials = [future.result() for future in futures]

        assert credentials == [("user", "token-1")] * 8
        assert identity_provider.requests == [True, True]

    @pytest.mark.timeout(10)
    def test_renewed_token_is_mapped_for_the_callback(self, make_provider):
        # The third request is the first renewal, and its token lives long
        # enough for no other renewal to follow
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS, SHORT_TTL_MS, LONG_TTL_MS)
        )
        provider = make_provider(identity_provider)
        callback = Mock()
        provider.on_next(callback)

        assert provider.get_credentials() == ("user", "token-1")
        wait_until(lambda: callback.called)

        callback.assert_called_once_with(("user", "token-3"))
        assert provider.get_credentials() == ("user", "token-3")
        assert identity_provider.requests == [True, True, True]

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_renewed_token_is_mapped_for_the_callback_async(self, make_provider):
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS, SHORT_TTL_MS, LONG_TTL_MS)
        )
        provider = make_provider(identity_provider)
        callback = AsyncMock()
        provider.on_next(callback)

        assert await provider.get_credentials_async() == ("user", "token-1")
        await wait_until_async(lambda: callback.await_count)

        callback.assert_awaited_once_with(("user", "token-3"))
        assert await provider.get_credentials_async() == ("user", "token-3")
        assert identity_provider.requests == [True, True, True]

    CLIENT_RE_AUTH = pytest.mark.parametrize(
        "credentials_mapper, auth_args",
        [
            pytest.param(
                claim_credentials_mapper("sub"), ("user", "token-3"), id="claim"
            ),
            pytest.param(
                lambda token: (token.get_value(),), ("token-3",), id="no username"
            ),
        ],
    )

    @CLIENT_RE_AUTH
    @pytest.mark.timeout(10)
    def test_client_re_authenticates_with_the_mapped_credentials(
        self, make_provider, credentials_mapper, auth_args
    ):
        provider = make_provider(
            FakeIdentityProvider(ttls_ms=(SHORT_TTL_MS, SHORT_TTL_MS, LONG_TTL_MS)),
            credentials_mapper,
        )
        pool = redis.ConnectionPool()
        free = Mock(
            spec=redis.Connection, retry=Retry(NoBackoff(), 0), _needs_auth=False
        )
        pool._available_connections.append(free)
        redis.Redis(connection_pool=pool, credential_provider=provider)

        provider.get_credentials()
        wait_until(lambda: free.read_response.called)

        free.send_command.assert_called_once_with("AUTH", *auth_args)

    @CLIENT_RE_AUTH
    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_client_re_authenticates_with_the_mapped_credentials_async(
        self, make_provider, credentials_mapper, auth_args
    ):
        provider = make_provider(
            FakeIdentityProvider(ttls_ms=(SHORT_TTL_MS, SHORT_TTL_MS, LONG_TTL_MS)),
            credentials_mapper,
        )
        pool = redis.asyncio.ConnectionPool()
        free = Mock(
            spec=redis.asyncio.Connection,
            retry=AsyncRetry(NoBackoff(), 0),
            _needs_auth=False,
        )
        pool._available_connections.append(free)
        redis.asyncio.Redis(connection_pool=pool, credential_provider=provider)

        await provider.get_credentials_async()
        await wait_until_async(lambda: free.read_response.await_count)

        free.send_command.assert_awaited_once_with("AUTH", *auth_args)

    @pytest.mark.timeout(10)
    def test_renewal_keeps_the_token_current_without_a_callback(self, make_provider):
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS, SHORT_TTL_MS, LONG_TTL_MS)
        )
        provider = make_provider(identity_provider)

        provider.get_credentials()

        wait_until(lambda: provider.get_credentials() == ("user", "token-3"))

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_renewal_keeps_the_token_current_without_a_callback_async(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS, SHORT_TTL_MS, LONG_TTL_MS)
        )
        provider = make_provider(identity_provider)

        await provider.get_credentials_async()
        await wait_until_async(lambda: len(identity_provider.requests) == 3)
        await asyncio.sleep(0)

        assert await provider.get_credentials_async() == ("user", "token-3")

    @pytest.mark.timeout(10)
    def test_failed_renewal_reaches_the_error_callback(
        self, make_provider, monkeypatch
    ):
        delay_renewal_retries(monkeypatch)
        error = RequestTokenErr("identity provider is down")
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS,), errors={3: error}
        )
        provider = make_provider(identity_provider)
        on_next = Mock()
        on_error = Mock()
        provider.on_next(on_next)
        provider.on_error(on_error)

        provider.get_credentials()
        wait_until(lambda: on_error.called)

        on_error.assert_called_once_with(error)
        on_next.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_failed_renewal_reaches_the_error_callback_async(
        self, make_provider, monkeypatch
    ):
        delay_renewal_retries(monkeypatch)
        error = RequestTokenErr("identity provider is down")
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS,), errors={3: error}
        )
        provider = make_provider(identity_provider)
        on_next = AsyncMock()
        on_error = AsyncMock()
        provider.on_next(on_next)
        provider.on_error(on_error)

        await provider.get_credentials_async()
        await wait_until_async(lambda: on_error.await_count)

        on_error.assert_awaited_once_with(error)
        on_next.assert_not_awaited()

    @pytest.mark.timeout(10)
    def test_error_callback_can_stop_the_provider_during_startup(self, make_provider):
        # The token manager's own request fails while get_credentials() waits
        # for it
        identity_provider = FakeIdentityProvider(errors={2: RequestTokenErr("down")})
        provider = make_provider(identity_provider)
        provider.on_error(lambda error: provider.stop())

        assert provider.get_credentials() == ("user", "token-1")
        assert not provider.is_streaming()

    @pytest.mark.timeout(10)
    def test_failing_error_callback_during_startup_does_not_fail_the_login(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider(errors={2: RequestTokenErr("down")})
        provider = make_provider(identity_provider)
        on_error = Mock(side_effect=RuntimeError("callback failed"))
        provider.on_error(on_error)

        assert provider.get_credentials() == ("user", "token-1")
        on_error.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_login_waiting_to_retry_keeps_the_renewal_of_a_later_login_async(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider(errors={1: RequestTokenErr("down")})
        provider = make_provider(identity_provider, retry_policy=RetryPolicy(1, 50))

        first = asyncio.ensure_future(provider.get_credentials_async())
        await wait_until_async(lambda: len(identity_provider.requests) == 1)
        second = await provider.get_credentials_async()

        assert second == ("user", "token-2")
        assert await first == ("user", "token-2")
        assert identity_provider.requests == [True, True, True, True]

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_stop_while_a_login_waits_to_retry_is_not_undone_async(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider(
            ttls_ms=(SHORT_TTL_MS,), errors={1: RequestTokenErr("down")}
        )
        provider = make_provider(identity_provider, retry_policy=RetryPolicy(1, 50))

        login = asyncio.ensure_future(provider.get_credentials_async())
        await wait_until_async(lambda: len(identity_provider.requests) == 1)
        provider.stop()

        assert await login == ("user", "token-2")
        assert not provider.is_streaming()
        # Six renewal intervals
        await asyncio.sleep(0.3)
        assert identity_provider.requests == [True, True]

    @pytest.mark.timeout(10)
    def test_expired_token_is_replaced_and_the_renewal_starts_again(
        self, make_provider, monkeypatch
    ):
        # The renewal does not recover before the token expires: the request
        # the token manager makes when it starts fails, and the retry comes
        # too late
        delay_renewal_retries(monkeypatch)
        identity_provider = FakeIdentityProvider(
            ttls_ms=(50, LONG_TTL_MS), errors={2: RequestTokenErr("down")}
        )
        provider = make_provider(identity_provider)
        on_error = Mock()
        provider.on_error(on_error)

        assert provider.get_credentials() == ("user", "token-1")
        on_error.assert_called_once()
        time.sleep(0.06)

        assert provider.get_credentials() == ("user", "token-3")
        assert identity_provider.requests == [True, True, True, True]

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_expired_token_is_replaced_and_the_renewal_starts_again_async(
        self, make_provider, monkeypatch
    ):
        delay_renewal_retries(monkeypatch)
        identity_provider = FakeIdentityProvider(
            ttls_ms=(50, LONG_TTL_MS), errors={2: RequestTokenErr("down")}
        )
        provider = make_provider(identity_provider)
        on_error = AsyncMock()
        provider.on_error(on_error)

        assert await provider.get_credentials_async() == ("user", "token-1")
        await wait_until_async(lambda: on_error.await_count)
        await asyncio.sleep(0.06)

        assert await provider.get_credentials_async() == ("user", "token-3")
        await wait_until_async(lambda: len(identity_provider.requests) == 4)
        assert identity_provider.requests == [True, True, True, True]

    @pytest.mark.timeout(10)
    def test_failed_renewal_is_retried_without_a_new_login(
        self, make_provider, monkeypatch
    ):
        speed_up_renewal_retries(monkeypatch)
        error = RequestTokenErr("down")
        # The request the token manager makes when it starts fails
        identity_provider = FakeIdentityProvider(errors={2: error})
        provider = make_provider(identity_provider)
        on_next = Mock()
        on_error = Mock()
        provider.on_next(on_next)
        provider.on_error(on_error)

        assert provider.get_credentials() == ("user", "token-1")
        wait_until(lambda: on_next.called)

        on_error.assert_called_once_with(error)
        on_next.assert_called_once_with(("user", "token-3"))
        assert provider.get_credentials() == ("user", "token-3")
        assert identity_provider.requests == [True, True, True]

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_failed_renewal_is_retried_without_a_new_login_async(
        self, make_provider, monkeypatch
    ):
        speed_up_renewal_retries(monkeypatch)
        error = RequestTokenErr("down")
        identity_provider = FakeIdentityProvider(errors={2: error})
        provider = make_provider(identity_provider)
        on_next = AsyncMock()
        on_error = AsyncMock()
        provider.on_next(on_next)
        provider.on_error(on_error)

        assert await provider.get_credentials_async() == ("user", "token-1")
        await wait_until_async(lambda: on_next.await_count)

        on_error.assert_awaited_once_with(error)
        on_next.assert_awaited_once_with(("user", "token-3"))
        assert await provider.get_credentials_async() == ("user", "token-3")
        assert identity_provider.requests == [True, True, True]

    def test_stop_forgets_the_token_and_the_next_call_starts_again(self, make_provider):
        identity_provider = FakeIdentityProvider()
        provider = make_provider(identity_provider)

        assert provider.get_credentials() == ("user", "token-1")
        provider.stop()

        assert not provider.is_streaming()
        assert provider.get_credentials() == ("user", "token-3")
        assert provider.is_streaming()

    @pytest.mark.asyncio
    async def test_stop_forgets_the_token_and_the_next_call_starts_again_async(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider()
        provider = make_provider(identity_provider)

        assert await provider.get_credentials_async() == ("user", "token-1")
        await wait_until_async(lambda: len(identity_provider.requests) == 2)
        provider.stop()

        assert not provider.is_streaming()
        assert await provider.get_credentials_async() == ("user", "token-3")
        assert provider.is_streaming()

    def test_login_token_does_not_come_from_the_identity_provider_cache(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider()
        cached = SimpleToken("cached", time.time() * 1000 + 1000, 0, {"sub": "user"})
        request_token = identity_provider.request_token
        identity_provider.request_token = lambda force_refresh=False: (
            request_token(force_refresh) if force_refresh else cached
        )
        provider = make_provider(identity_provider)

        assert provider.get_credentials() == ("user", "token-1")

    @pytest.mark.asyncio
    async def test_login_token_does_not_come_from_the_identity_provider_cache_async(
        self, make_provider
    ):
        identity_provider = FakeIdentityProvider()
        cached = SimpleToken("cached", time.time() * 1000 + 1000, 0, {"sub": "user"})
        request_token = identity_provider.request_token
        identity_provider.request_token = lambda force_refresh=False: (
            request_token(force_refresh) if force_refresh else cached
        )
        provider = make_provider(identity_provider)

        assert await provider.get_credentials_async() == ("user", "token-1")

    @pytest.mark.timeout(10)
    def test_renewal_in_flight_during_stop_is_dropped(self, make_provider):
        release = threading.Event()
        renewing = threading.Event()
        identity_provider = FakeIdentityProvider(ttls_ms=(SHORT_TTL_MS,))
        request_token = identity_provider.request_token

        def slow_renewal(force_refresh=False):
            if len(identity_provider.requests) == 2:
                renewing.set()
                release.wait()
            return request_token(force_refresh)

        identity_provider.request_token = slow_renewal
        provider = make_provider(identity_provider)
        callback = Mock()
        provider.on_next(callback)

        provider.get_credentials()
        renewing.wait()
        provider.stop()
        release.set()
        wait_until(lambda: len(identity_provider.requests) == 3)

        callback.assert_not_called()
        assert not provider.is_streaming()

    @pytest.mark.timeout(10)
    def test_multiple_callbacks_fan_out_and_isolate_errors(self, make_provider):
        provider = make_provider(FakeIdentityProvider(ttls_ms=(SHORT_TTL_MS,)))
        received = []

        def failing_cb(creds):
            raise RuntimeError("boom")

        def second_cb(creds):
            received.append(creds)

        provider.on_next(failing_cb)
        provider.on_next(second_cb)
        provider.on_next(second_cb)  # duplicate suppressed
        provider._is_streaming = True

        with pytest.raises(RuntimeError, match="boom"):
            provider._on_token(SimpleToken("tok-1", time.time() * 1000 + 1000, 0, {"sub": "user"}))
        assert received == [("user", "tok-1")]

        err_received = []
        provider.on_error(lambda e: (_ for _ in ()).throw(ValueError("err1")))
        provider.on_error(lambda e: err_received.append(str(e)))
        with pytest.raises(ValueError, match="err1"):
            provider._on_token_error(RequestTokenErr("down"))
        assert err_received == ["down"]

    @pytest.mark.asyncio
    @pytest.mark.timeout(10)
    async def test_multiple_callbacks_fan_out_async(self, make_provider):
        provider = make_provider(FakeIdentityProvider(ttls_ms=(SHORT_TTL_MS,)))
        received = []

        async def failing_cb(creds):
            raise RuntimeError("async-boom")

        async def second_cb(creds):
            received.append(creds)

        provider.on_next(failing_cb)
        provider.on_next(second_cb)
        provider.on_next(second_cb)
        provider._is_streaming = True

        with pytest.raises(RuntimeError, match="async-boom"):
            await provider._on_token_async(SimpleToken("tok-2", time.time() * 1000 + 1000, 0, {"sub": "user"}))
        assert received == [("user", "tok-2")]

    @pytest.mark.timeout(10)
    def test_garbage_collected_bound_method_listener_is_pruned(self, make_provider):
        import gc

        provider = make_provider(FakeIdentityProvider(ttls_ms=(SHORT_TTL_MS,)))

        class Listener:
            def __init__(self):
                self.seen = []

            def on_creds(self, creds):
                self.seen.append(creds)

        kept = Listener()
        temp = Listener()
        provider.on_next(temp.on_creds)
        provider.on_next(kept.on_creds)
        del temp
        gc.collect()

        provider._is_streaming = True
        provider._on_token(SimpleToken("tok-3", time.time() * 1000 + 1000, 0, {"sub": "user"}))
        assert kept.seen == [("user", "tok-3")]
        assert len(provider._on_next_callbacks) == 1
