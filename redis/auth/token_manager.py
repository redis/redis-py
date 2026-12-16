import asyncio
import logging
import threading
from datetime import datetime, timezone
from time import sleep
from typing import Any, Awaitable, Callable, Union

from redis.auth.err import RequestTokenErr, TokenRenewalErr
from redis.auth.idp import IdentityProviderInterface
from redis.auth.token import TokenResponse
from redis.backoff import ExponentialWithJitterBackoff

logger = logging.getLogger(__name__)

# TODO: in the next major release, make the renewal retry backoff configurable in
# TokenManagerConfig.
# The base wait, in seconds, that the backoff after failed renewal rounds grows from.
_RENEWAL_RETRY_BASE_DELAY_S = 1.0
# The longest wait, in seconds, before the next renewal round after a failed one.
_RENEWAL_RETRY_MAX_DELAY_S = 30.0
# The lowest that the time left on the last renewed token can bring that longest
# wait down to, so the rounds just before the token expires do not run back to back.
_RENEWAL_RETRY_MIN_MAX_DELAY_S = 1.0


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
    def __init__(
        self,
        expiration_refresh_ratio: float,
        lower_refresh_bound_millis: int,
        token_request_execution_timeout_in_ms: int,
        retry_policy: RetryPolicy,
    ):
        self._expiration_refresh_ratio = expiration_refresh_ratio
        self._lower_refresh_bound_millis = lower_refresh_bound_millis
        self._token_request_execution_timeout_in_ms = (
            token_request_execution_timeout_in_ms
        )
        self._retry_policy = retry_policy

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

    def get_token_request_execution_timeout_in_ms(self) -> int:
        """
        Represents the maximum time in milliseconds to wait
        for a token request to complete.

        :return: int
        """
        return self._token_request_execution_timeout_in_ms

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
        # Failed renewal rounds since the last successful one
        self._renewal_failures = 0
        # Expiry of the last token a renewal round fetched
        self._renewed_token_expires_at_ms: float | None = None
        # Changed by every start and stop. A renewal round runs only while this
        # is the value it was scheduled with, so a round that outlives stop()
        # changes nothing and schedules no other round.
        self._generation = 0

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
        generation = self._generation
        self._listener = listener
        self._reset_renewal_state()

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
                self._renew_token(generation, skip_initial)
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
        self._generation += 1
        generation = self._generation
        self._listener = listener
        self._reset_renewal_state()

        loop = asyncio.get_running_loop()
        init_event = asyncio.Event()

        # Wraps the async callback with async wrapper to schedule with loop.call_later()
        wrapped = _async_to_sync_wrapper(
            loop, self._renew_token_async, generation, skip_initial, init_event
        )
        self._init_timer = loop.call_later(initial_delay_in_ms / 1000, wrapped)
        logger.info("Token manager started")

        if block_for_initial:
            await init_event.wait()

        return self.stop

    def stop(self):
        self._generation += 1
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
        return self._acquire_token(force_refresh)

    async def acquire_token_async(self, force_refresh=False) -> TokenResponse:
        return await self._acquire_token_async(force_refresh)

    def _acquire_token(
        self, force_refresh: bool = False, generation: int | None = None
    ) -> TokenResponse:
        """
        Request a token, and retry a ``RequestTokenErr`` as the retry policy says.

        A renewal round passes its generation, so that it makes no further
        attempt once the renewal has been stopped or started again. The last
        error is raised instead.
        """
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
                if generation is not None and generation != self._generation:
                    raise

    async def _acquire_token_async(
        self, force_refresh: bool = False, generation: int | None = None
    ) -> TokenResponse:
        """
        Request a token, and retry a ``RequestTokenErr`` as the retry policy says.

        A renewal round passes its generation, so that it makes no further
        attempt once the renewal has been stopped or started again. The last
        error is raised instead.
        """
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
                await asyncio.sleep(retry_policy.get_delay_in_ms() / 1000)
                if generation is not None and generation != self._generation:
                    raise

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

    def _reset_renewal_state(self) -> None:
        """Forget the failed rounds and the token of an earlier start."""
        self._renewal_failures = 0
        self._renewed_token_expires_at_ms = None

    def _renewal_retry_delay(self) -> float:
        """
        Return the wait, in seconds, before the renewal round after a failed one.

        The wait backs off exponentially, with jitter, from
        ``_RENEWAL_RETRY_BASE_DELAY_S``, as failed rounds add up.
        It is at most the time left until the last renewed token expires, so a
        retry runs while open connections can still be re-authenticated.
        That limit never goes below ``_RENEWAL_RETRY_MIN_MAX_DELAY_S``, so the
        rounds just before the token expires do not run back to back.
        It is also at most ``_RENEWAL_RETRY_MAX_DELAY_S``, so the retries go on
        at that pace once the token has expired.
        Each call counts one more failed round.
        """
        cap = _RENEWAL_RETRY_MAX_DELAY_S
        expires_at_ms = self._renewed_token_expires_at_ms
        if expires_at_ms is not None:
            time_left = (
                expires_at_ms - datetime.now(timezone.utc).timestamp() * 1000
            ) / 1000
            if time_left > 0:
                cap = min(cap, max(time_left, _RENEWAL_RETRY_MIN_MAX_DELAY_S))

        failures = self._renewal_failures
        self._renewal_failures += 1
        return ExponentialWithJitterBackoff(
            cap=cap, base=_RENEWAL_RETRY_BASE_DELAY_S
        ).compute(failures)

    def _on_renewal_error(self, error: Exception) -> None:
        """Pass a renewal error to the listener, and log one the listener raises."""
        if self._listener.on_error is None:
            return
        try:
            self._listener.on_error(error)
        except Exception:
            # The renewal failure is already logged, and listeners may raise on
            # every error by design
            logger.debug("Token renewal error callback failed", exc_info=True)

    async def _on_renewal_error_async(self, error: Exception) -> None:
        """Pass a renewal error to the listener, and log one the listener raises."""
        if self._listener.on_error is None:
            return
        try:
            await self._listener.on_error(error)
        except Exception:
            # The renewal failure is already logged, and listeners may raise on
            # every error by design
            logger.debug("Token renewal error callback failed", exc_info=True)

    def _renew_token(self, generation: int, skip_initial: bool = False):
        """
        Task to renew token from identity provider.
        Schedules renewal tasks based on token TTL.

        A round that cannot get a valid token is retried with backoff, see
        ``_renewal_retry_delay``. Every failed round is logged and passed to the
        listener's ``on_error``.
        A round scheduled before the last start or stop returns without changing
        anything.
        """

        if generation != self._generation:
            return

        try:
            token_res = self._acquire_token(force_refresh=True, generation=generation)
            if token_res.get_token().is_expired():
                raise TokenRenewalErr("Requested token is expired")
        except Exception as e:
            if generation != self._generation:
                return
            delay = self._renewal_retry_delay()
            logger.warning(
                f"Token renewal failed, next attempt in {delay:.3f} seconds: {e!r}"
            )
            self._on_renewal_error(e)
            # The callback may have stopped the renewal
            if generation != self._generation:
                return
            # Scheduled after the callback, so that rounds never overlap
            loop = asyncio.get_running_loop()
            self._next_timer = loop.call_later(delay, self._renew_token, generation)
            return

        if generation != self._generation:
            return
        self._renewal_failures = 0
        self._renewed_token_expires_at_ms = token_res.get_token().get_expires_at_ms()

        try:
            delay = self._calculate_renewal_delay(
                token_res.get_token().get_expires_at_ms(),
                token_res.get_token().get_received_at_ms(),
            )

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
                # The callback may have stopped the renewal
                if generation != self._generation:
                    return

            if delay > 0:
                loop = asyncio.get_running_loop()
                self._next_timer = loop.call_later(delay, self._renew_token, generation)
                logger.info(f"Next token renewal scheduled in {delay} seconds")

            if callback_error is not None:
                raise TokenRenewalErr(callback_error) from callback_error

            return token_res
        except Exception as e:
            logger.warning(f"Token renewal failed: {e!r}")
            self._on_renewal_error(e)

    async def _renew_token_async(
        self,
        generation: int,
        skip_initial: bool = False,
        init_event: asyncio.Event | None = None,
    ):
        """
        Async task to renew tokens from identity provider.
        Schedules renewal tasks based on token TTL.

        A round that cannot get a valid token is retried with backoff, see
        ``_renewal_retry_delay``. Every failed round is logged and passed to the
        listener's ``on_error``.
        A round scheduled before the last start or stop returns without changing
        anything.
        """

        try:
            if generation != self._generation:
                return

            try:
                token_res = await self._acquire_token_async(
                    force_refresh=True, generation=generation
                )
                if token_res.get_token().is_expired():
                    raise TokenRenewalErr("Requested token is expired")
            except Exception as e:
                if generation != self._generation:
                    return
                delay = self._renewal_retry_delay()
                logger.warning(
                    f"Token renewal failed, next attempt in {delay:.3f} seconds: {e!r}"
                )
                await self._on_renewal_error_async(e)
                # The callback may have stopped the renewal
                if generation != self._generation:
                    return
                # Scheduled after the callback, so that rounds never overlap
                loop = asyncio.get_running_loop()
                wrapped = _async_to_sync_wrapper(
                    loop, self._renew_token_async, generation
                )
                self._next_timer = loop.call_later(delay, wrapped)
                return

            if generation != self._generation:
                return
            self._renewal_failures = 0
            self._renewed_token_expires_at_ms = (
                token_res.get_token().get_expires_at_ms()
            )

            try:
                delay = self._calculate_renewal_delay(
                    token_res.get_token().get_expires_at_ms(),
                    token_res.get_token().get_received_at_ms(),
                )

                if self._listener.on_next is None:
                    logger.warning(
                        "No registered callback for token renewal task. "
                        "Renewal cancelled"
                    )
                    return

                callback_error = None
                if not skip_initial:
                    try:
                        await self._listener.on_next(token_res.get_token())
                    except Exception as e:
                        callback_error = e
                    # The callback may have stopped the renewal
                    if generation != self._generation:
                        return

                if delay > 0:
                    loop = asyncio.get_running_loop()
                    wrapped = _async_to_sync_wrapper(
                        loop, self._renew_token_async, generation
                    )
                    logger.info(f"Next token renewal scheduled in {delay} seconds")
                    self._next_timer = loop.call_later(delay, wrapped)

                if callback_error is not None:
                    raise TokenRenewalErr(callback_error) from callback_error
            except Exception as e:
                logger.warning(f"Token renewal failed: {e!r}")
                await self._on_renewal_error_async(e)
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
