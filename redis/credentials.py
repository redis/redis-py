import logging
from abc import ABC, abstractmethod
from typing import Any, Callable, Optional

from redis.auth.token import TokenInterface

logger = logging.getLogger(__name__)

# What a credential provider returns: (password,) or (username, password)
CredentialsT = tuple[str] | tuple[str, str]
# What a streaming credential provider passes to the re-authentication callback
ReAuthCredentialsT = CredentialsT | TokenInterface


def _re_auth_args(credentials: ReAuthCredentialsT) -> CredentialsT:
    """
    Return the ``AUTH`` arguments for the value a streaming credential provider
    passed to its callback.

    Credentials are sent unchanged. Older providers pass a token instead. For
    backward compatibility it is mapped as before: its ``oid`` claim is the
    username and its value is the password.
    """
    if isinstance(credentials, (tuple, list)):
        return credentials
    return credentials.try_get("oid"), credentials.get_value()


class CredentialProvider:
    """
    Credentials Provider.
    """

    def get_credentials(self) -> CredentialsT:
        raise NotImplementedError("get_credentials must be implemented")

    async def get_credentials_async(self) -> CredentialsT:
        logger.warning(
            "This method is added for backward compatibility. "
            "Please override it in your implementation."
        )
        return self.get_credentials()


class StreamingCredentialProvider(CredentialProvider, ABC):
    """
    Credential provider that streams credentials in the background.
    """

    @abstractmethod
    def on_next(self, callback: Callable[[Any], None]):
        """
        Specifies the callback that should be invoked
        when the next credentials will be retrieved.

        The provider calls it with the new credentials, in the same form that
        ``get_credentials()`` returns: ``(password,)`` or
        ``(username, password)``. The client sends them to Redis unchanged, so
        the provider decides the username.

        For backward compatibility, a provider may still pass a token. The
        client then uses the token's ``oid`` claim as the username.

        Args:
            callback: Called with the new credentials. Must be a coroutine
                function when the provider is used with an asyncio client.
        """
        pass

    @abstractmethod
    def on_error(self, callback: Callable[[Exception], None]):
        pass

    @abstractmethod
    def is_streaming(self) -> bool:
        pass


class UsernamePasswordCredentialProvider(CredentialProvider):
    """
    Simple implementation of CredentialProvider that just wraps static
    username and password.
    """

    def __init__(self, username: Optional[str] = None, password: Optional[str] = None):
        self.username = username or ""
        self.password = password or ""

    def get_credentials(self):
        if self.username:
            return self.username, self.password
        return (self.password,)

    async def get_credentials_async(self) -> CredentialsT:
        return self.get_credentials()
