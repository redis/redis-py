import asyncio
import logging
import threading
from datetime import datetime, timezone
from time import sleep
from typing import Any, Awaitable, Callable, Union

from redis.auth.err import RequestTokenErr, TokenRenewalErr
from redis.auth.idp import IdentityProviderInterface
from redis.auth.token import TokenResponse
from redis.utils import SENTINEL, deprecated_args, deprecated_function

logger = logging.getLogger(__name__)

# The default deadline of each attempt to get a token.
DEFAULT_REQUEST_TIMEOUT_IN_MS = 30000


class CredentialsListener:
    """
    Listeners that will be notified on events related to credentials.
    Accepts callbacks and awaitable callbacks.
    """

    def __init__(self):
        self._on_next = None
        self._on_error = None

    @property
    def on_next(self) -> Union[Callable[[Any], None], Awaitable]:
        return self._on_next

    @on_next.setter
    def on_next(self, callback: Union[Callable[[Any], None], Awaitable]) -> None:
        self._on_next = callback

    @property
    def on_error(self) -> Union[Callable[[Exception], None], Awaitable]:
        return self._on_error

    @on_error.setter
    def on_error(self, callback: Union[Callable[[Exception], None], Awaitable]) -> None:
        self._on_error = callback


class RetryPolicy:
    def __init__(self, max_attempts: int, delay_in_ms: float):
        self.max_attempts = max_attempts
        self.delay_in_ms = delay_in_ms

    def get_max_attempts(self) -> int:
        """
        Retry attempts before exception will be thrown.

        :return: int
        """
        return self.max_attempts

    def get_delay_in_ms(self) -> float:
        """
        Delay between retries in seconds.

        :return: int
        """
        return self.delay_in_ms


class TokenManagerConfig:
    """
    Configuration of a :class:`TokenManager`.

    Args:
        expiration_refresh_ratio: The ratio of a token's lifetime at which a
            refresh is triggered.
        lower_refresh_bound_millis: The minimum time in milliseconds before
            token expiration to trigger a refresh.
        token_request_execution_timeout_in_ms: Deprecated and not enforced.
            Use ``request_timeout_in_ms`` instead.
        retry_policy: The retry policy for token requests. Required.
        request_timeout_in_ms: The deadline in milliseconds for each attempt
            to get a token in ``TokenManager.acquire_token_async``.
            The values mean:

            - Not passed: ``DEFAULT_REQUEST_TIMEOUT_IN_MS`` (30 seconds).
            - ``None``: no deadline.
            - A value greater than 0: the deadline of each attempt.
            - 0 or a negative value: the same as not passed.

            An attempt that does not finish in time fails with
            ``RequestTokenErr``, and the retry policy applies to it as to any
            other failed attempt.
            With a deadline, the longest wait in ``acquire_token_async`` is
            ``(max_attempts + 1) * request_timeout_in_ms`` plus
            ``max_attempts * delay_in_ms``.
            The deadline ends only the wait. The request keeps running in its
            worker thread until the identity provider returns, so give the
            identity provider its own HTTP timeout to end the request itself.
            A request that never returns keeps a thread of the default executor
            of the event loop, and ``asyncio.run()`` waits for that thread when
            it shuts down.
            The sync ``TokenManager.acquire_token`` does not apply this
            deadline. It relies on the HTTP timeout of the identity provider.
    """

    @deprecated_args(
        args_to_warn=["token_request_execution_timeout_in_ms"],
        reason="Use 'request_timeout_in_ms' instead. "
        "The value of 'token_request_execution_timeout_in_ms' is not enforced.",
        version="9.0.0",
    )
    def __init__(
        self,
        expiration_refresh_ratio: float,
        lower_refresh_bound_millis: int,
        token_request_execution_timeout_in_ms: int | object = SENTINEL,
        retry_policy: RetryPolicy | object = SENTINEL,
        *,
        request_timeout_in_ms: float | None | object = SENTINEL,
    ):
        if retry_policy is SENTINEL:
            raise TypeError(
                "TokenManagerConfig.__init__() missing required argument: "
                "'retry_policy'"
            )
        self._expiration_refresh_ratio = expiration_refresh_ratio
        self._lower_refresh_bound_millis = lower_refresh_bound_millis
        self._token_request_execution_timeout_in_ms = (
            None
            if token_request_execution_timeout_in_ms is SENTINEL
            else token_request_execution_timeout_in_ms
        )
        self._retry_policy = retry_policy
        if request_timeout_in_ms is None:
            self._request_timeout_in_ms = None
        elif request_timeout_in_ms is SENTINEL or request_timeout_in_ms <= 0:
            self._request_timeout_in_ms = DEFAULT_REQUEST_TIMEOUT_IN_MS
        else:
            self._request_timeout_in_ms = request_timeout_in_ms

    def get_expiration_refresh_ratio(self) -> float:
        """
        Represents the ratio of a token's lifetime at which a refresh should be triggered. # noqa: E501
        For example, a value of 0.75 means the token should be refreshed
        when 75% of its lifetime has elapsed (or when 25% of its lifetime remains).

        :return: float
        """

        return self._expiration_refresh_ratio

    def get_lower_refresh_bound_millis(self) -> int:
        """
        Represents the minimum time in milliseconds before token expiration
        to trigger a refresh, in milliseconds.
        This value sets a fixed lower bound for when a token refresh should occur,
        regardless of the token's total lifetime.
        If set to 0 there will be no lower bound and the refresh will be triggered
        based on the expirationRefreshRatio only.

        :return: int
        """
        return self._lower_refresh_bound_millis

    @deprecated_function(
        reason="Use 'get_request_timeout_in_ms' instead. "
        "The value of 'token_request_execution_timeout_in_ms' is not enforced.",
        version="9.0.0",
    )
    def get_token_request_execution_timeout_in_ms(self) -> int | None:
        """
        Deprecated and not enforced. Use :meth:`get_request_timeout_in_ms`.

        :return: The value passed as ``token_request_execution_timeout_in_ms``,
            or None when it was not passed.
        """
        return self._token_request_execution_timeout_in_ms

    def get_request_timeout_in_ms(self) -> float | None:
        """
        Represents the deadline in milliseconds for each attempt to get a token
        in ``TokenManager.acquire_token_async``.

        :return: The deadline, or None when no deadline is applied.
        """
        return self._request_timeout_in_ms

    def get_retry_policy(self) -> RetryPolicy:
        """
        Represents the retry policy for token requests.

        :return: RetryPolicy
        """
        return self._retry_policy


class TokenManager:
    def __init__(
        self, identity_provider: IdentityProviderInterface, config: TokenManagerConfig
    ):
        self._idp = identity_provider
        self._config = config
        self._next_timer = None
        self._listener = None
        self._init_timer = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def __del__(self):
        logger.info("Token manager are disposed")
        self.stop()

    def start(
        self,
        listener: CredentialsListener,
        skip_initial: bool = False,
    ) -> Callable[[], None]:
        """Start renewal on a background event loop and wait for initialization."""
        self.stop()
        self._listener = listener

        # Startup waits synchronously, so renewal must run on a separate loop.
        loop = asyncio.new_event_loop()
        self._loop = loop

        # Use threading.Event to signal when loop is ready
        loop_ready = threading.Event()
        init_done = threading.Event()

        def start_loop():
            # This runs in the background thread. First, bind the event loop to
            # this thread, then signal that the loop is ready so the calling
            # thread can safely schedule work (via call_soon_threadsafe) before
            # we block in run_forever().
            asyncio.set_event_loop(loop)
            loop_ready.set()  # Signal that loop is ready for cross-thread use
            try:
                loop.run_forever()
            finally:
                loop.close()
                # Shutdown may cancel the initial callback before it runs.
                init_done.set()

        try:
            thread = threading.Thread(target=start_loop, daemon=True)
            thread.start()
        except BaseException:
            loop.close()
            raise

        # Wait for the loop to be ready before scheduling
        loop_ready.wait()

        def renew_with_callback():
            try:
                self._renew_token(skip_initial)
            finally:
                init_done.set()

        # Schedule using call_soon_threadsafe for thread-safe scheduling
        try:
            self._init_timer = loop.call_soon_threadsafe(renew_with_callback)
        except RuntimeError:
            # Concurrent shutdown may close the loop before initial scheduling.
            if not loop.is_closed():
                raise
        logger.info("Token manager started")

        # Blocks using thread-safe Event
        init_done.wait()
        return self.stop

    async def start_async(
        self,
        listener: CredentialsListener,
        block_for_initial: bool = False,
        initial_delay_in_ms: float = 0,
        skip_initial: bool = False,
    ) -> Callable[[], None]:
        self._listener = listener

        loop = asyncio.get_running_loop()
        init_event = asyncio.Event()

        # Wraps the async callback with async wrapper to schedule with loop.call_later()
        wrapped = _async_to_sync_wrapper(
            loop, self._renew_token_async, skip_initial, init_event
        )
        self._init_timer = loop.call_later(initial_delay_in_ms / 1000, wrapped)
        logger.info("Token manager started")

        if block_for_initial:
            await init_event.wait()

        return self.stop

    def stop(self):
        if self._init_timer is not None:
            self._init_timer.cancel()
        if self._next_timer is not None:
            self._next_timer.cancel()

        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                # A concurrent stop may have already closed this loop.
                if not loop.is_closed():
                    raise

    def acquire_token(self, force_refresh=False) -> TokenResponse:
        retries = 0
        while True:
            try:
                token = self._idp.request_token(force_refresh)
                return TokenResponse(token)
            except RequestTokenErr:
                retry_policy = self._config.get_retry_policy()
                if retries >= retry_policy.get_max_attempts():
                    raise
                retries += 1
                sleep(retry_policy.get_delay_in_ms() / 1000)

    async def acquire_token_async(self, force_refresh=False) -> TokenResponse:
        timeout_in_ms = self._config.get_request_timeout_in_ms()
        timeout = None if timeout_in_ms is None else timeout_in_ms / 1000
        retries = 0
        while True:
            try:
                # The identity providers are sync, so the request runs in a
                # worker thread and does not block the event loop.
                try:
                    async with asyncio.timeout(timeout) as deadline:
                        token = await asyncio.to_thread(
                            self._idp.request_token, force_refresh
                        )
                except TimeoutError as e:
                    # A TimeoutError of the identity provider itself is not
                    # a deadline.
                    if not deadline.expired():
                        raise
                    raise RequestTokenErr(
                        f"Token request timed out after {timeout_in_ms} ms"
                    ) from e
                return TokenResponse(token)
            except RequestTokenErr:
                retry_policy = self._config.get_retry_policy()
                if retries >= retry_policy.get_max_attempts():
                    raise
                retries += 1
                await asyncio.sleep(retry_policy.get_delay_in_ms() / 1000)

    def _calculate_renewal_delay(self, expire_date: float, issue_date: float) -> float:
        delay_for_lower_refresh = self._delay_for_lower_refresh(expire_date)
        delay_for_ratio_refresh = self._delay_for_ratio_refresh(expire_date, issue_date)
        delay = min(delay_for_ratio_refresh, delay_for_lower_refresh)

        return 0 if delay < 0 else delay / 1000

    def _delay_for_lower_refresh(self, expire_date: float):
        return (
            expire_date
            - self._config.get_lower_refresh_bound_millis()
            - (datetime.now(timezone.utc).timestamp() * 1000)
        )

    def _delay_for_ratio_refresh(self, expire_date: float, issue_date: float):
        token_ttl = expire_date - issue_date
        refresh_before = token_ttl - (
            token_ttl * self._config.get_expiration_refresh_ratio()
        )

        return (
            expire_date
            - refresh_before
            - (datetime.now(timezone.utc).timestamp() * 1000)
        )

    def _renew_token(self, skip_initial: bool = False):
        """
        Task to renew token from identity provider.
        Schedules renewal tasks based on token TTL.
        """

        try:
            token_res = self.acquire_token(force_refresh=True)
            delay = self._calculate_renewal_delay(
                token_res.get_token().get_expires_at_ms(),
                token_res.get_token().get_received_at_ms(),
            )

            if token_res.get_token().is_expired():
                raise TokenRenewalErr("Requested token is expired")

            if self._listener.on_next is None:
                logger.warning(
                    "No registered callback for token renewal task. Renewal cancelled"
                )
                return

            callback_error = None
            if not skip_initial:
                try:
                    self._listener.on_next(token_res.get_token())
                except Exception as e:
                    callback_error = e

            if delay > 0:
                loop = asyncio.get_running_loop()
                self._next_timer = loop.call_later(delay, self._renew_token)
                logger.info(f"Next token renewal scheduled in {delay} seconds")

            if callback_error is not None:
                raise TokenRenewalErr(callback_error) from callback_error

            return token_res
        except Exception as e:
            if self._listener.on_error is None:
                raise e

            self._listener.on_error(e)

    async def _renew_token_async(
        self, skip_initial: bool = False, init_event: asyncio.Event = None
    ):
        """
        Async task to renew tokens from identity provider.
        Schedules renewal tasks based on token TTL.
        """

        try:
            token_res = await self.acquire_token_async(force_refresh=True)
            delay = self._calculate_renewal_delay(
                token_res.get_token().get_expires_at_ms(),
                token_res.get_token().get_received_at_ms(),
            )

            if token_res.get_token().is_expired():
                raise TokenRenewalErr("Requested token is expired")

            if self._listener.on_next is None:
                logger.warning(
                    "No registered callback for token renewal task. Renewal cancelled"
                )
                return

            callback_error = None
            if not skip_initial:
                try:
                    await self._listener.on_next(token_res.get_token())
                except Exception as e:
                    callback_error = e

            if delay > 0:
                loop = asyncio.get_running_loop()
                wrapped = _async_to_sync_wrapper(loop, self._renew_token_async)
                logger.info(f"Next token renewal scheduled in {delay} seconds")
                self._next_timer = loop.call_later(delay, wrapped)

            if callback_error is not None:
                raise TokenRenewalErr(callback_error) from callback_error
        except Exception as e:
            if self._listener.on_error is None:
                raise e

            await self._listener.on_error(e)
        finally:
            if init_event:
                init_event.set()


def _async_to_sync_wrapper(loop, coro_func, *args, **kwargs):
    """
    Wraps an asynchronous function so it can be used with loop.call_later.

    :param loop: The event loop in which the coroutine will be executed.
    :param coro_func: The coroutine function to wrap.
    :param args: Positional arguments to pass to the coroutine function.
    :param kwargs: Keyword arguments to pass to the coroutine function.
    :return: A regular function suitable for loop.call_later.
    """

    def wrapped():
        # Schedule the coroutine in the event loop
        asyncio.ensure_future(coro_func(*args, **kwargs), loop=loop)

    return wrapped
