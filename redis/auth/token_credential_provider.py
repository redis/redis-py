import logging
import threading
import types
import weakref
from typing import Any, Callable

from redis.auth.err import InvalidTokenSchemaErr
from redis.auth.idp import IdentityProviderInterface
from redis.auth.token import TokenInterface
from redis.auth.token_manager import (
    CredentialsListener,
    TokenManager,
    TokenManagerConfig,
)
from redis.credentials import CredentialsT, StreamingCredentialProvider

logger = logging.getLogger(__name__)

# Maps a token from the identity provider to the credentials sent to Redis
CredentialsMapper = Callable[[TokenInterface], CredentialsT]


def claim_credentials_mapper(claim: str) -> CredentialsMapper:
    """
    Create a mapper that uses a token claim as the username.

    Args:
        claim: Name of the claim that holds the username, for example ``sub``.

    Returns:
        A mapper that returns the claim value as the username and the token
        as the password. It raises ``InvalidTokenSchemaErr`` if the token
        does not have the claim.
    """

    def mapper(token: TokenInterface) -> CredentialsT:
        username = token.try_get(claim)
        if not username:
            raise InvalidTokenSchemaErr([claim])
        return username, token.get_value()

    return mapper


class TokenCredentialProvider(StreamingCredentialProvider):
    """
    Streaming credential provider backed by an identity provider.

    The first request for credentials acquires a token and starts background
    renewal. Later requests reuse the current token, and each renewed token
    is passed to the registered callback. The credentials mapper decides
    which credentials are sent to Redis for a token, both at login and on
    every renewal.

    The provider works with any identity provider: it does not read any token
    claims itself.
    """

    def __init__(
        self,
        identity_provider: IdentityProviderInterface,
        token_manager_config: TokenManagerConfig,
        credentials_mapper: CredentialsMapper,
    ):
        """
        Initialize a new TokenCredentialProvider.

        Args:
            identity_provider: The identity provider to request tokens from.
            token_manager_config: Controls when tokens are renewed and how
                failed requests are retried.
            credentials_mapper: Maps a token to ``(password,)`` or
                ``(username, password)``.
        """
        self._token_mgr = TokenManager(identity_provider, token_manager_config)
        self._credentials_mapper = credentials_mapper
        self._token: TokenInterface | None = None
        self._is_streaming = False
        self._on_next_callbacks: list[Callable[[Any], None]] = []
        self._on_error_callbacks: list[Callable[[Exception], None]] = []
        self._lock = threading.Lock()
        # Number of stop() calls. get_credentials_async() cannot hold a lock
        # while it waits for its token, so it compares this value instead.
        self._stop_count = 0

    def get_credentials(self) -> CredentialsT:
        """
        Return the credentials for the current token.

        Acquires a token and starts background renewal if there is no
        current token or the current one has expired. The token is requested
        anew, never taken from the identity provider's cache.
        """
        startup_errors = None
        with self._lock:
            token = self._token
            if token is None or token.is_expired():
                # The renewal is scheduled from a token that the token manager
                # requests right after this one. A cached token could expire
                # long before that renewal.
                token = self._token_mgr.acquire_token(force_refresh=True).get_token()
                startup_errors = []
                listener = CredentialsListener()
                listener.on_next = self._on_token
                # start() waits for that request, which runs in another
                # thread. An error callback that called stop() from there
                # would wait for the lock held here, so the error is kept
                # until the lock is released.
                listener.on_error = startup_errors.append
                self._token_mgr.start(listener, skip_initial=True)
                listener.on_error = self._on_token_error
                self._token = token
                self._is_streaming = True
        if startup_errors:
            try:
                self._on_token_error(startup_errors[0])
            except Exception:
                # As for any other renewal, the error does not fail the login
                logger.exception("Unhandled error from the token renewal")
        return self._credentials_mapper(token)

    async def get_credentials_async(self) -> CredentialsT:
        """
        Return the credentials for the current token.

        Acquires a token and starts background renewal if there is no
        current token or the current one has expired. The token is requested
        anew, never taken from the identity provider's cache.
        """
        token = self._token
        if token is None or token.is_expired():
            stop_count = self._stop_count
            # As in get_credentials(): a cached token could expire long before
            # the first renewal
            new_token = (
                await self._token_mgr.acquire_token_async(force_refresh=True)
            ).get_token()
            # A failed request is retried after a pause. Another call may have
            # started the renewal in the meantime; its token is the one to use.
            token = self._token
            if token is None or token.is_expired():
                token = new_token
                # After a stop() during that pause the provider stays stopped,
                # as in get_credentials(), where stop() waits for the login
                if stop_count == self._stop_count:
                    listener = CredentialsListener()
                    listener.on_next = self._on_token_async
                    listener.on_error = self._on_token_error_async
                    # start_async() does not cancel timers from an earlier start
                    self._token_mgr.stop()
                    await self._token_mgr.start_async(listener, skip_initial=True)
                    self._token = token
                    self._is_streaming = True
        return self._credentials_mapper(token)

    @staticmethod
    def _wrap_callback(callback: Callable[..., Any]) -> Callable[[], Callable[..., Any] | None]:
        if isinstance(callback, types.MethodType):
            try:
                return weakref.WeakMethod(callback)
            except TypeError:
                return lambda: callback
        return lambda: callback

    def _snapshot_callbacks(
        self, refs: list[Callable[[], Callable[..., Any] | None]]
    ) -> list[Callable[..., Any]]:
        live_refs = []
        callbacks = []
        for ref in refs:
            cb = ref()
            if cb is not None:
                live_refs.append(ref)
                callbacks.append(cb)
        refs[:] = live_refs
        return callbacks

    def on_next(self, callback: Callable[[Any], None]):
        with self._lock:
            callbacks = self._snapshot_callbacks(self._on_next_callbacks)
            if callback not in callbacks:
                self._on_next_callbacks.append(self._wrap_callback(callback))

    def on_error(self, callback: Callable[[Exception], None]):
        with self._lock:
            callbacks = self._snapshot_callbacks(self._on_error_callbacks)
            if callback not in callbacks:
                self._on_error_callbacks.append(self._wrap_callback(callback))

    def is_streaming(self) -> bool:
        return self._is_streaming

    def stop(self) -> None:
        """
        Stop token renewal and discard the current token.

        The next request for credentials acquires a new token and restarts
        renewal.
        """
        with self._lock:
            self._stop_count += 1
            self._token_mgr.stop()
            self._token = None
            self._is_streaming = False

    def _on_token(self, token: TokenInterface) -> None:
        credentials = self._credentials_mapper(token)
        with self._lock:
            # Ignore a renewal that was in flight when stop() was called
            if not self._is_streaming:
                return
            self._token = token
            callbacks = self._snapshot_callbacks(self._on_next_callbacks)
        first_error = None
        for callback in callbacks:
            with self._lock:
                if not self._is_streaming or self._token is not token:
                    break
            try:
                callback(credentials)
            except Exception as err:
                if first_error is None:
                    first_error = err
        if first_error is not None:
            raise first_error

    async def _on_token_async(self, token: TokenInterface) -> None:
        credentials = self._credentials_mapper(token)
        # Ignore a renewal that was in flight when stop() was called
        if not self._is_streaming:
            return
        self._token = token
        with self._lock:
            callbacks = self._snapshot_callbacks(self._on_next_callbacks)
        first_error = None
        for callback in callbacks:
            if not self._is_streaming or self._token is not token:
                break
            try:
                await callback(credentials)
            except Exception as err:
                if first_error is None:
                    first_error = err
        if first_error is not None:
            raise first_error

    def _on_token_error(self, error: Exception) -> None:
        with self._lock:
            callbacks = self._snapshot_callbacks(self._on_error_callbacks)
        if not callbacks:
            raise error
        first_error = None
        for callback in callbacks:
            try:
                callback(error)
            except Exception as err:
                if first_error is None:
                    first_error = err
        if first_error is not None:
            raise first_error

    async def _on_token_error_async(self, error: Exception) -> None:
        with self._lock:
            callbacks = self._snapshot_callbacks(self._on_error_callbacks)
        if not callbacks:
            raise error
        first_error = None
        for callback in callbacks:
            try:
                await callback(error)
            except Exception as err:
                if first_error is None:
                    first_error = err
        if first_error is not None:
            raise first_error
