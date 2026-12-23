import functools
import gc
import random
import string
import threading
import time
import weakref
from time import sleep
from typing import Optional, Tuple, Union
from unittest.mock import Mock, call, patch

import pytest
import redis
from redis import AuthenticationError, DataError, Redis, ResponseError
from redis.auth.err import RequestTokenErr
from redis.auth.token import SimpleToken
from redis.backoff import NoBackoff
from redis.connection import (
    Connection,
    ConnectionInterface,
    ConnectionPool,
    parse_url,
)
from redis.credentials import CredentialProvider, UsernamePasswordCredentialProvider
from redis.event import (
    AfterPubSubConnectionInstantiationEvent,
    ClientType,
    RegisterReAuthForPubSub,
)
from redis.exceptions import ConnectionError, RedisError
from redis.retry import Retry
from redis.utils import str_if_bytes
from tests.conftest import (
    _get_client,
    get_credential_provider,
    get_endpoint,
    skip_if_redis_enterprise,
    stop_credential_provider,
)
from tests.entraid_utils import AuthType

try:
    from redis_entraid.cred_provider import EntraIdCredentialsProvider
except ImportError:
    EntraIdCredentialsProvider = None


def _wait_until_passes(check, timeout=5.0):
    """Re-run ``check`` until its assertions pass, or re-raise at the deadline."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            check()
            return
        except AssertionError:
            if time.monotonic() >= deadline:
                raise
            sleep(0.01)


@pytest.fixture()
def endpoint(request):
    endpoint_name = request.config.getoption("--endpoint-name")

    try:
        return get_endpoint(endpoint_name)
    except FileNotFoundError as e:
        pytest.skip(
            f"Skipping scenario test because endpoints file is missing: {str(e)}"
        )


@pytest.fixture()
def r_entra(request, endpoint):
    credential_provider = request.param.get("cred_provider_class", None)
    single_connection = request.param.get("single_connection_client", False)

    if credential_provider is not None:
        credential_provider = get_credential_provider(request)

    try:
        with _get_client(
            redis.Redis,
            request,
            credential_provider=credential_provider,
            single_connection_client=single_connection,
            from_url=endpoint,
        ) as client:
            yield client
    finally:
        stop_credential_provider(credential_provider)


class NoPassCredProvider(CredentialProvider):
    def get_credentials(self) -> Union[Tuple[str], Tuple[str, str]]:
        return "username", ""


class FlakyCredProvider(CredentialProvider):
    """Fails on the first fetch only, as a token or secrets backend can."""

    def __init__(self):
        self.calls = 0

    def get_credentials(self) -> Union[Tuple[str], Tuple[str, str]]:
        self.calls += 1
        if self.calls == 1:
            raise RequestTokenErr("token endpoint unavailable")
        return "username", "password"


class RandomAuthCredProvider(CredentialProvider):
    def __init__(self, user: Optional[str], endpoint: str):
        self.user = user
        self.endpoint = endpoint

    @functools.lru_cache(maxsize=10)
    def get_credentials(self) -> Union[Tuple[str, str], Tuple[str]]:
        def get_random_string(length):
            letters = string.ascii_lowercase
            result_str = "".join(random.choice(letters) for i in range(length))
            return result_str

        if self.user:
            auth_token: str = get_random_string(5) + self.user + "_" + self.endpoint
            return self.user, auth_token
        else:
            auth_token: str = get_random_string(5) + self.endpoint
            return (auth_token,)


def init_acl_user(r, request, username, password):
    # reset the user
    r.acl_deluser(username)
    if password:
        assert (
            r.acl_setuser(
                username,
                enabled=True,
                passwords=["+" + password],
                keys="~*",
                commands=[
                    "+ping",
                    "+command",
                    "+info",
                    "+select",
                    "+flushdb",
                    "+cluster",
                ],
            )
            is True
        )
    else:
        assert (
            r.acl_setuser(
                username,
                enabled=True,
                keys="~*",
                commands=[
                    "+ping",
                    "+command",
                    "+info",
                    "+select",
                    "+flushdb",
                    "+cluster",
                ],
                nopass=True,
            )
            is True
        )

    if request is not None:

        def teardown():
            r.acl_deluser(username)

        request.addfinalizer(teardown)


def init_required_pass(r, request, password):
    r.config_set("requirepass", password)

    def teardown():
        try:
            r.auth(password)
        except (ResponseError, AuthenticationError):
            r.auth("default", "")
        r.config_set("requirepass", "")

    request.addfinalizer(teardown)


class TestCredentialsProvider:
    @skip_if_redis_enterprise()
    def test_only_pass_without_creds_provider(self, r, request):
        # test for default user (`username` is supposed to be optional)
        password = "password"
        init_required_pass(r, request, password)
        assert r.auth(password) is True

        r2 = _get_client(redis.Redis, request, flushdb=False, password=password)

        assert r2.ping() is True

    @skip_if_redis_enterprise()
    def test_user_and_pass_without_creds_provider(self, r, request):
        """
        Test backward compatibility with username and password
        """
        # test for other users
        username = "username"
        password = "password"

        init_acl_user(r, request, username, password)
        r2 = _get_client(
            redis.Redis, request, flushdb=False, username=username, password=password
        )

        assert r2.ping() is True

    @pytest.mark.parametrize("username", ["username", None])
    @skip_if_redis_enterprise()
    @pytest.mark.onlynoncluster
    def test_credential_provider_with_supplier(self, r, request, username):
        creds_provider = RandomAuthCredProvider(
            user=username,
            endpoint="localhost",
        )

        password = creds_provider.get_credentials()[-1]

        if username:
            init_acl_user(r, request, username, password)
        else:
            init_required_pass(r, request, password)

        r2 = _get_client(
            redis.Redis, request, flushdb=False, credential_provider=creds_provider
        )

        assert r2.ping() is True

    @skip_if_redis_enterprise()
    def test_credential_provider_no_password_success(self, r, request):
        init_acl_user(r, request, "username", "")
        r2 = _get_client(
            redis.Redis,
            request,
            flushdb=False,
            credential_provider=NoPassCredProvider(),
        )
        assert r2.ping() is True

    @pytest.mark.onlynoncluster
    @skip_if_redis_enterprise()
    def test_credential_provider_no_password_error(self, r, request):
        init_acl_user(r, request, "username", "password")
        with pytest.raises(AuthenticationError) as e:
            _get_client(
                redis.Redis,
                request,
                flushdb=False,
                credential_provider=NoPassCredProvider(),
            )
        assert e.match("invalid username-password")

    @pytest.mark.onlynoncluster
    @skip_if_redis_enterprise()
    def test_credential_provider_error_does_not_skip_authentication(self, r, request):
        init_acl_user(r, request, "username", "password")
        provider = FlakyCredProvider()
        r2 = _get_client(
            redis.Redis,
            request,
            flushdb=False,
            single_connection_client=False,
            credential_provider=provider,
        )

        with pytest.raises(RequestTokenErr):
            r2.ping()

        # The failed connection must not be reused as if the handshake had run
        assert r2.ping() is True
        assert provider.calls == 2
        assert "username" in [client["user"] for client in r.client_list()]

    @pytest.mark.onlynoncluster
    @skip_if_redis_enterprise()
    def test_password_and_username_together_with_cred_provider_raise_error(
        self, r, request
    ):
        init_acl_user(r, request, "username", "password")
        cred_provider = UsernamePasswordCredentialProvider(
            username="username", password="password"
        )
        with pytest.raises(DataError) as e:
            _get_client(
                redis.Redis,
                request,
                flushdb=False,
                username="username",
                password="password",
                credential_provider=cred_provider,
            )
        assert e.match(
            "'username' and 'password' cannot be passed along with "
            "'credential_provider'."
        )

    @pytest.mark.onlynoncluster
    @skip_if_redis_enterprise()
    def test_change_username_password_on_existing_connection(self, r, request):
        username = "origin_username"
        password = "origin_password"
        new_username = "new_username"
        new_password = "new_password"

        def teardown():
            r.acl_deluser(new_username)

        request.addfinalizer(teardown)

        init_acl_user(r, request, username, password)
        r2 = _get_client(
            redis.Redis, request, flushdb=False, username=username, password=password
        )
        assert r2.ping() is True
        conn = r2.connection_pool.get_connection()
        conn.send_command("PING")
        assert str_if_bytes(conn.read_response()) == "PONG"
        assert conn.username == username
        assert conn.password == password
        init_acl_user(r, request, new_username, new_password)
        conn.password = new_password
        conn.username = new_username
        conn.send_command("PING")
        assert str_if_bytes(conn.read_response()) == "PONG"


class TestUsernamePasswordCredentialProvider:
    @skip_if_redis_enterprise()
    def test_user_pass_credential_provider_acl_user_and_pass(self, r, request):
        username = "username"
        password = "password"
        provider = UsernamePasswordCredentialProvider(username, password)
        assert provider.username == username
        assert provider.password == password
        assert provider.get_credentials() == (username, password)
        init_acl_user(r, request, provider.username, provider.password)
        r2 = _get_client(
            redis.Redis, request, flushdb=False, credential_provider=provider
        )
        assert r2.ping() is True

    @skip_if_redis_enterprise()
    def test_user_pass_provider_only_password(self, r, request):
        password = "password"
        provider = UsernamePasswordCredentialProvider(password=password)
        assert provider.username == ""
        assert provider.password == password
        assert provider.get_credentials() == (password,)

        init_required_pass(r, request, password)

        r2 = _get_client(
            redis.Redis, request, flushdb=False, credential_provider=provider
        )
        assert r2.auth(provider.password) is True
        assert r2.ping() is True


@pytest.mark.fixed_client
@pytest.mark.skipif(not EntraIdCredentialsProvider, reason="requires redis-entraid")
class TestStreamingCredentialProvider:
    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_re_auth_all_connections(self, credential_provider):
        mock_connection = Mock(spec=ConnectionInterface)
        mock_connection.retry = Retry(NoBackoff(), 0)
        mock_connection.host = "localhost"
        mock_connection.port = 6379
        mock_connection.db = 0
        mock_another_connection = Mock(spec=ConnectionInterface)
        mock_another_connection.host = "localhost"
        mock_another_connection.port = 6379
        mock_another_connection.db = 0
        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.return_value = mock_connection
        mock_pool._available_connections = [mock_connection, mock_another_connection]
        mock_pool._lock = threading.RLock()
        auth_token = None

        def re_auth_callback(token):
            nonlocal auth_token
            auth_token = token
            with mock_pool._lock:
                for conn in mock_pool._available_connections:
                    conn.send_command("AUTH", token.try_get("oid"), token.get_value())
                    conn.read_response()

        mock_pool.re_auth_callback = re_auth_callback

        Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )

        credential_provider.get_credentials()

        # the re-auth runs in the background; poll instead of sleeping
        def reauth_done():
            assert auth_token is not None
            mock_connection.send_command.assert_has_calls(
                [call("AUTH", auth_token.try_get("oid"), auth_token.get_value())]
            )
            mock_another_connection.send_command.assert_has_calls(
                [call("AUTH", auth_token.try_get("oid"), auth_token.get_value())]
            )

        _wait_until_passes(reauth_done)

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_re_auth_with_a_token_takes_the_username_from_the_oid_claim(
        self, credential_provider
    ):
        """A provider that passes a token to the callback keeps working."""
        pool = ConnectionPool()
        free = Mock(spec=Connection, retry=Retry(NoBackoff(), 0), _needs_auth=False)
        pool._available_connections.append(free)
        Redis(connection_pool=pool, credential_provider=credential_provider)

        username, token = credential_provider.get_credentials()

        def reauth_done():
            free.send_command.assert_called_with("AUTH", username, token)

        _wait_until_passes(reauth_done)
        assert username == "username"

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_re_auth_partial_connections(self, credential_provider):
        mock_connection = Mock(spec=ConnectionInterface)
        mock_connection.retry = Retry(NoBackoff(), 3)
        mock_connection.host = "localhost"
        mock_connection.port = 6379
        mock_connection.db = 0
        mock_another_connection = Mock(spec=ConnectionInterface)
        mock_another_connection.retry = Retry(NoBackoff(), 3)
        mock_another_connection.host = "localhost"
        mock_another_connection.port = 6379
        mock_another_connection.db = 0
        mock_failed_connection = Mock(spec=ConnectionInterface)
        mock_failed_connection.read_response.side_effect = ConnectionError(
            "Failed auth"
        )
        mock_failed_connection.retry = Retry(NoBackoff(), 3)
        mock_failed_connection.host = "localhost"
        mock_failed_connection.port = 6379
        mock_failed_connection.db = 0
        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.return_value = mock_connection
        mock_pool._available_connections = [
            mock_connection,
            mock_another_connection,
            mock_failed_connection,
        ]
        mock_pool._lock = threading.RLock()

        def _raise(error: RedisError):
            pass

        def re_auth_callback(token):
            with mock_pool._lock:
                for conn in mock_pool._available_connections:
                    conn.retry.call_with_retry(
                        lambda: conn.send_command(
                            "AUTH", token.try_get("oid"), token.get_value()
                        ),
                        lambda error: _raise(error),
                    )
                    conn.retry.call_with_retry(
                        lambda: conn.read_response(), lambda error: _raise(error)
                    )

        mock_pool.re_auth_callback = re_auth_callback

        Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )

        credential_provider.get_credentials()

        # the re-auth runs in the background; poll instead of sleeping
        def reauth_done():
            mock_connection.read_response.assert_has_calls([call()])
            mock_another_connection.read_response.assert_has_calls([call()])
            mock_failed_connection.read_response.assert_has_calls(
                [call(), call(), call()]
            )

        _wait_until_passes(reauth_done)

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_re_auth_pub_sub_in_resp3(self, credential_provider):
        mock_pubsub_connection = Mock(spec=ConnectionInterface)
        mock_pubsub_connection.get_protocol.return_value = 3
        mock_pubsub_connection.should_reconnect = Mock(return_value=False)
        mock_pubsub_connection.credential_provider = credential_provider
        mock_pubsub_connection.retry = Retry(NoBackoff(), 3)
        mock_pubsub_connection.host = "localhost"
        mock_pubsub_connection.port = 6379
        mock_pubsub_connection.db = 0
        mock_another_connection = Mock(spec=ConnectionInterface)
        mock_another_connection.retry = Retry(NoBackoff(), 3)
        mock_another_connection.host = "localhost"
        mock_another_connection.port = 6379
        mock_another_connection.db = 0

        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.side_effect = [
            mock_pubsub_connection,
            mock_another_connection,
        ]
        mock_pool._available_connections = [mock_another_connection]
        mock_pool._lock = threading.RLock()
        auth_token = None

        def re_auth_callback(token):
            nonlocal auth_token
            auth_token = token
            with mock_pool._lock:
                for conn in mock_pool._available_connections:
                    conn.send_command("AUTH", token.try_get("oid"), token.get_value())
                    conn.read_response()

        mock_pool.re_auth_callback = re_auth_callback

        r = Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )
        p = r.pubsub()
        p.subscribe("test")
        credential_provider.get_credentials()

        # the re-auth runs in the background; poll instead of sleeping
        def reauth_done():
            assert auth_token is not None
            mock_pubsub_connection.send_command.assert_has_calls(
                [
                    call("SUBSCRIBE", "test", check_health=True),
                    call("AUTH", auth_token.try_get("oid"), auth_token.get_value()),
                ]
            )
            mock_another_connection.send_command.assert_has_calls(
                [call("AUTH", auth_token.try_get("oid"), auth_token.get_value())]
            )

        _wait_until_passes(reauth_done)

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_do_not_re_auth_closed_pub_sub_connection(self, credential_provider):
        mock_pubsub_connection = Mock(spec=ConnectionInterface)
        mock_pubsub_connection.get_protocol.return_value = 3
        mock_pubsub_connection.should_reconnect = Mock(return_value=False)
        mock_pubsub_connection.credential_provider = credential_provider
        mock_pubsub_connection.retry = Retry(NoBackoff(), 3)
        mock_pubsub_connection.host = "localhost"
        mock_pubsub_connection.port = 6379
        mock_pubsub_connection.db = 0
        mock_another_connection = Mock(spec=ConnectionInterface)
        mock_another_connection.retry = Retry(NoBackoff(), 3)
        mock_another_connection.host = "localhost"
        mock_another_connection.port = 6379
        mock_another_connection.db = 0

        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.side_effect = [
            mock_pubsub_connection,
            mock_another_connection,
        ]
        mock_pool._available_connections = [mock_another_connection]
        mock_pool._lock = threading.RLock()
        auth_token = None

        def re_auth_callback(token):
            nonlocal auth_token
            auth_token = token
            with mock_pool._lock:
                for conn in mock_pool._available_connections:
                    conn.send_command("AUTH", token.try_get("oid"), token.get_value())
                    conn.read_response()

        mock_pool.re_auth_callback = re_auth_callback

        r = Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )
        p = r.pubsub()
        p.subscribe("test")
        # The connection goes back to the pool, where another caller may be
        # using it by the time the token is rotated
        p.close()
        mock_pool.release.assert_called_once_with(mock_pubsub_connection)
        credential_provider.get_credentials()

        # the re-auth runs in the background; poll instead of sleeping
        def reauth_done():
            assert auth_token is not None
            mock_another_connection.send_command.assert_has_calls(
                [call("AUTH", auth_token.try_get("oid"), auth_token.get_value())]
            )

        _wait_until_passes(reauth_done)
        mock_pubsub_connection.send_command.assert_called_once_with(
            "SUBSCRIBE", "test", check_health=True
        )

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_dropped_pub_sub_releases_connection(self, credential_provider):
        mock_pubsub_connection = Mock(spec=ConnectionInterface)
        mock_pubsub_connection.get_protocol.return_value = 3
        mock_pubsub_connection.should_reconnect = Mock(return_value=False)
        mock_pubsub_connection.credential_provider = credential_provider
        mock_pubsub_connection.retry = Retry(NoBackoff(), 3)
        mock_pubsub_connection.host = "localhost"
        mock_pubsub_connection.port = 6379
        mock_pubsub_connection.db = 0

        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.return_value = mock_pubsub_connection
        mock_pool._available_connections = []
        mock_pool._lock = threading.RLock()

        r = Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )
        p = r.pubsub()
        p.subscribe("test")
        mock_pubsub_connection.send_command.assert_called_once_with(
            "SUBSCRIBE", "test", check_health=True
        )
        # The mocks recorded on_connect, a bound method that would keep the
        # pubsub alive on its own
        mock_pool.reset_mock()
        mock_pubsub_connection.reset_mock()

        # The re-auth listener must not keep the pubsub alive: a pubsub dropped
        # without close() still has to run __del__ and return its connection
        del p
        gc.collect()
        mock_pool.release.assert_called_once_with(mock_pubsub_connection)

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_close_pub_sub_waits_for_in_flight_re_auth(self, credential_provider):
        order = []
        auth_sent = threading.Event()
        released = threading.Event()

        mock_pubsub_connection = Mock(spec=ConnectionInterface)
        mock_pubsub_connection.get_protocol.return_value = 3
        mock_pubsub_connection.should_reconnect = Mock(return_value=False)
        mock_pubsub_connection.credential_provider = credential_provider
        mock_pubsub_connection.retry = Retry(NoBackoff(), 3)
        mock_pubsub_connection.host = "localhost"
        mock_pubsub_connection.port = 6379
        mock_pubsub_connection.db = 0

        def send_command(*args, **kwargs):
            if args[0] == "AUTH" and not auth_sent.is_set():
                order.append("auth sent")
                auth_sent.set()
                # Park mid-rotation: if close() does not wait for the lock it
                # releases the connection here, which ends the wait early
                released.wait(timeout=1.0)

        def read_response(*args, **kwargs):
            if auth_sent.is_set() and "auth read" not in order:
                order.append("auth read")

        mock_pubsub_connection.send_command.side_effect = send_command
        mock_pubsub_connection.read_response.side_effect = read_response

        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.return_value = mock_pubsub_connection
        mock_pool._available_connections = []
        mock_pool._lock = threading.RLock()

        def release(connection):
            order.append("released")
            released.set()

        mock_pool.release.side_effect = release

        r = Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )
        p = r.pubsub()
        p.subscribe("test")
        credential_provider.get_credentials()
        assert auth_sent.wait(timeout=5.0)

        closer = threading.Thread(target=p.close)
        closer.start()
        closer.join(timeout=5.0)
        assert not closer.is_alive()

        # The release waits for the re-auth to finish reading its reply,
        # instead of handing a connection mid-exchange back to the pool
        assert order == ["auth sent", "auth read", "released"]

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_re_auth_keeps_the_pub_sub_alive_while_sending_auth(
        self, credential_provider
    ):
        mock_pubsub_connection = Mock(spec=ConnectionInterface)
        mock_pubsub_connection.get_protocol.return_value = 3
        mock_pubsub_connection.should_reconnect = Mock(return_value=False)
        mock_pubsub_connection.credential_provider = credential_provider
        mock_pubsub_connection.retry = Retry(NoBackoff(), 3)
        mock_pubsub_connection.host = "localhost"
        mock_pubsub_connection.port = 6379
        mock_pubsub_connection.db = 0

        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.return_value = mock_pubsub_connection
        mock_pool._available_connections = []
        mock_pool._lock = threading.RLock()

        def make_handler(pubsub):
            # A handler that holds its pubsub, as a user handler commonly does.
            # The pubsub is then reachable only through that cycle, so dropping
            # the test's own reference leaves it alive until a collection runs.
            def handler(message):
                return pubsub

            return handler

        r = Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )
        p = r.pubsub()
        p.subscribe(test=make_handler(p))
        listener = RegisterReAuthForPubSub()
        listener.listen(
            AfterPubSubConnectionInstantiationEvent(
                p.connection,
                mock_pool,
                ClientType.SYNC,
                p._lock,
                pubsub=p,
            )
        )
        pubsub_ref = weakref.ref(p)
        observed = []
        # The mocks recorded on_connect, a bound method that would keep the
        # pubsub alive on its own
        mock_pool.reset_mock()
        mock_pubsub_connection.reset_mock()

        def send_command(*args, **kwargs):
            if args[0] == "AUTH":
                # The re-auth's own reference is the only one left: if it drops
                # it before the AUTH, __del__ runs reset() on this thread, which
                # re-enters the lock and releases the connection
                gc.collect()
                observed.append(
                    (pubsub_ref() is not None, mock_pool.release.call_count)
                )

        mock_pubsub_connection.send_command.side_effect = send_command

        del p
        listener._re_auth(SimpleToken("token", -1, time.time() * 1000, {"oid": "user"}))

        assert observed == [(True, 0)]

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_do_not_re_auth_pub_sub_in_resp2(self, credential_provider):
        mock_pubsub_connection = Mock(spec=ConnectionInterface)
        mock_pubsub_connection.get_protocol.return_value = 2
        mock_pubsub_connection.should_reconnect = Mock(return_value=False)
        mock_pubsub_connection.credential_provider = credential_provider
        mock_pubsub_connection.retry = Retry(NoBackoff(), 3)
        mock_pubsub_connection.host = "localhost"
        mock_pubsub_connection.port = 6379
        mock_pubsub_connection.db = 0
        mock_another_connection = Mock(spec=ConnectionInterface)
        mock_another_connection.retry = Retry(NoBackoff(), 3)
        mock_another_connection.host = "localhost"
        mock_another_connection.port = 6379
        mock_another_connection.db = 0

        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.side_effect = [
            mock_pubsub_connection,
            mock_another_connection,
        ]
        mock_pool._available_connections = [mock_another_connection]
        mock_pool._lock = threading.RLock()
        auth_token = None

        def re_auth_callback(token):
            nonlocal auth_token
            auth_token = token
            with mock_pool._lock:
                for conn in mock_pool._available_connections:
                    conn.send_command("AUTH", token.try_get("oid"), token.get_value())
                    conn.read_response()

        mock_pool.re_auth_callback = re_auth_callback

        r = Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )
        p = r.pubsub()
        p.subscribe("test")
        credential_provider.get_credentials()

        # the re-auth runs in the background; poll instead of sleeping
        def reauth_done():
            assert auth_token is not None
            mock_pubsub_connection.send_command.assert_has_calls(
                [
                    call("SUBSCRIBE", "test", check_health=True),
                ]
            )
            mock_another_connection.send_command.assert_has_calls(
                [call("AUTH", auth_token.try_get("oid"), auth_token.get_value())]
            )

        _wait_until_passes(reauth_done)

    @pytest.mark.parametrize(
        "credential_provider",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "cred_provider_kwargs": {"expiration_refresh_ratio": 0.00005},
                "mock_idp": True,
            }
        ],
        indirect=True,
    )
    def test_fails_on_token_renewal(self, credential_provider):
        credential_provider._token_mgr._idp.request_token.side_effect = [
            RequestTokenErr,
            RequestTokenErr,
            RequestTokenErr,
            RequestTokenErr,
        ]
        mock_connection = Mock(spec=ConnectionInterface)
        mock_connection.retry = Retry(NoBackoff(), 0)
        mock_connection.host = "localhost"
        mock_connection.port = 6379
        mock_connection.db = 0
        mock_another_connection = Mock(spec=ConnectionInterface)
        mock_another_connection.host = "localhost"
        mock_another_connection.port = 6379
        mock_another_connection.db = 0
        mock_pool = Mock(spec=ConnectionPool)
        mock_pool.connection_kwargs = {
            "credential_provider": credential_provider,
        }
        mock_pool.get_connection.return_value = mock_connection
        mock_pool._available_connections = [mock_connection, mock_another_connection]
        mock_pool._lock = threading.RLock()

        Redis(
            connection_pool=mock_pool,
            credential_provider=credential_provider,
        )

        with pytest.raises(RequestTokenErr):
            credential_provider.get_credentials()


@pytest.mark.onlynoncluster
@pytest.mark.cp_integration
@pytest.mark.skipif(not EntraIdCredentialsProvider, reason="requires redis-entraid")
class TestEntraIdCredentialsProvider:
    @pytest.mark.parametrize(
        "r_entra",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "single_connection_client": False,
            },
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "single_connection_client": True,
            },
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "idp_kwargs": {"auth_type": AuthType.DEFAULT_AZURE_CREDENTIAL},
            },
        ],
        ids=["pool", "single", "DefaultAzureCredential"],
        indirect=True,
    )
    @pytest.mark.onlynoncluster
    @pytest.mark.cp_integration
    def test_auth_pool_with_credential_provider(self, r_entra: redis.Redis):
        assert r_entra.ping() is True

    @pytest.mark.parametrize(
        "r_entra",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "single_connection_client": False,
            },
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "single_connection_client": True,
            },
        ],
        ids=["pool", "single"],
        indirect=True,
    )
    @pytest.mark.onlynoncluster
    @pytest.mark.cp_integration
    def test_auth_pipeline_with_credential_provider(self, r_entra: redis.Redis):
        pipe = r_entra.pipeline()

        pipe.set("key", "value")
        pipe.get("key")

        assert pipe.execute() == [True, b"value"]

    @pytest.mark.parametrize(
        "r_entra",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
            },
        ],
        indirect=True,
    )
    @pytest.mark.onlynoncluster
    @pytest.mark.cp_integration
    def test_auth_pubsub_with_credential_provider(self, r_entra: redis.Redis):
        p = r_entra.pubsub()
        p.subscribe("entraid")

        r_entra.publish("entraid", "test")
        r_entra.publish("entraid", "test")

        assert p.get_message()["type"] == "subscribe"
        assert p.get_message()["type"] == "message"


@pytest.mark.onlycluster
@pytest.mark.cp_integration
@pytest.mark.skipif(not EntraIdCredentialsProvider, reason="requires redis-entraid")
class TestClusterEntraIdCredentialsProvider:
    @pytest.mark.parametrize(
        "r_entra",
        [
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "single_connection_client": False,
            },
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "single_connection_client": True,
            },
            {
                "cred_provider_class": EntraIdCredentialsProvider,
                "idp_kwargs": {"auth_type": AuthType.DEFAULT_AZURE_CREDENTIAL},
            },
        ],
        ids=["pool", "single", "DefaultAzureCredential"],
        indirect=True,
    )
    @pytest.mark.onlycluster
    @pytest.mark.cp_integration
    def test_auth_pool_with_credential_provider(self, r_entra: redis.Redis):
        assert r_entra.ping() is True


@pytest.mark.onlynoncluster
@skip_if_redis_enterprise()
class TestRejectedReAuthToken:
    """A rejected token does not stop the renewal or fail a finished command."""

    USER = "re_auth_rejected_token"

    def test_rejected_token_does_not_fail_commands_or_stop_the_renewal(
        self, request, r
    ):
        r.acl_setuser(self.USER, enabled=True, passwords=["+old"], commands=["+@all"])
        pool = redis.ConnectionPool.from_url(
            request.config.getoption("--redis-url"), username=self.USER, password="old"
        )
        try:
            free = pool.get_connection()
            in_use = pool.get_connection()
            pool.release(free)
            # Not valid on the server yet, as on a proxy that lags behind
            token = SimpleToken("new", -1, time.time() * 1000, {"oid": self.USER})

            with pytest.raises(AuthenticationError):
                pool.re_auth_callback(token)

            # The rejection kept the free connection's socket and marked it
            # for a new handshake. It and the in-use one still have the token
            # pending
            free_sock = free._sock
            assert free_sock is not None
            assert free._needs_auth
            assert free._re_auth_token is token
            assert in_use._re_auth_token is token
            in_use.send_command("PING")
            assert in_use.read_response() == b"PONG"
            # The deferred AUTH is rejected too, which must not fail the release
            in_use_sock = in_use._sock
            pool.release(in_use)
            assert in_use._re_auth_token is token
            assert in_use._sock is in_use_sock
            assert in_use._needs_auth

            # The handshake runs again on the same socket and authenticates
            # with current credentials, which replaces the pending AUTH
            client = Redis(connection_pool=pool, single_connection_client=True)
            assert str_if_bytes(client.acl_whoami()) == self.USER
            assert client.connection._sock in (free_sock, in_use_sock)
            assert not client.connection._needs_auth
            assert client.connection._re_auth_token is None
            client.close()
        finally:
            pool.disconnect()
            r.acl_deluser(self.USER)


@pytest.mark.onlynoncluster
@skip_if_redis_enterprise()
class TestAuthErrorKeepsTheSocket:
    """
    An auth error keeps the connection's socket. The handshake runs again on
    it before its next use.
    """

    USER = "auth_error_keeps_the_socket"

    @pytest.fixture
    def user(self, r):
        r.acl_setuser(
            self.USER,
            enabled=True,
            passwords=["+secret"],
            commands=["+@all"],
            keys=["*"],
            channels=["*"],
        )
        yield self.USER
        r.acl_deluser(self.USER)

    @pytest.fixture
    def connects(self):
        opened = []
        original = Connection._connect

        def counting_connect(conn):
            opened.append(conn)
            return original(conn)

        with patch.object(Connection, "_connect", counting_connect):
            yield opened

    def _client(self, request, **kwargs):
        # Honour --protocol, as _get_client does: the RESP2 handshake sends AUTH,
        # the RESP3 one HELLO AUTH
        protocol = request.config.getoption("--protocol")
        if protocol and "protocol" not in kwargs:
            kwargs["protocol"] = protocol
        return Redis.from_url(
            request.config.getoption("--redis-url"),
            retry=Retry(NoBackoff(), 1),
            **kwargs,
        )

    def test_handshake_runs_again_on_the_same_socket(self, request, user, connects):
        class FlakyProvider(CredentialProvider):
            def __init__(self):
                self.calls = 0

            def get_credentials(self):
                self.calls += 1
                if self.calls == 1:
                    return user, "wrong"
                return user, "secret"

        provider = FlakyProvider()
        client = self._client(request, credential_provider=provider)
        try:
            assert str_if_bytes(client.acl_whoami()) == user
            assert provider.calls == 2
            assert len(connects) == 1
        finally:
            client.close()

    def test_user_connect_func_drops_the_socket_as_before(
        self, request, user, connects
    ):
        # Any error while a user redis_connect_func runs disconnects, even one
        # from the built-in handshake it calls
        class FlakyProvider(CredentialProvider):
            def __init__(self):
                self.calls = 0

            def get_credentials(self):
                self.calls += 1
                if self.calls == 1:
                    return user, "wrong"
                return user, "secret"

        def connect_func(conn):
            conn.on_connect()
            conn.send_command("CLIENT", "SETNAME", "custom")
            assert conn.read_response() == b"OK"

        client = self._client(
            request,
            credential_provider=FlakyProvider(),
            redis_connect_func=connect_func,
        )
        try:
            assert str_if_bytes(client.client_getname()) == "custom"
            # The rejected handshake dropped its socket; the retry opened one
            assert len(connects) == 2
        finally:
            client.close()

    def test_auth_error_in_a_user_connect_func_drops_the_socket(
        self, request, user, connects
    ):
        def connect_func(conn):
            conn.on_connect()
            # Its own AUTH, after the built-in handshake succeeded
            conn.send_command("AUTH", user, "wrong")
            conn.read_response()

        client = self._client(
            request, username=user, password="secret", redis_connect_func=connect_func
        )
        try:
            with pytest.raises(AuthenticationError):
                client.ping()
            # Each attempt opened a new socket: one, then one for the retry
            assert len(connects) == 2
            assert not any(conn.is_connected for conn in connects)
        finally:
            client.close()

    @pytest.mark.parametrize("factory", ["from_url", "constructor"])
    def test_failed_single_connection_setup_closes_the_socket(
        self, request, user, connects, factory
    ):
        # The caller gets no client to close the pool it created
        url = request.config.getoption("--redis-url")
        kwargs = {"username": user, "password": "wrong"}
        with pytest.raises(AuthenticationError):
            if factory == "from_url":
                self._client(request, single_connection_client=True, **kwargs)
            else:
                Redis(
                    **parse_url(url),
                    retry=Retry(NoBackoff(), 1),
                    single_connection_client=True,
                    **kwargs,
                )
        assert connects
        assert not any(conn.is_connected for conn in connects)

    def test_failed_single_connection_setup_keeps_a_given_pool(
        self, request, user, connects
    ):
        # The caller owns the pool, and its next client reuses the socket
        pool = ConnectionPool.from_url(
            request.config.getoption("--redis-url"),
            username=user,
            password="wrong",
            retry=Retry(NoBackoff(), 0),
        )
        try:
            with pytest.raises(AuthenticationError):
                Redis(connection_pool=pool, single_connection_client=True)
            [conn] = connects
            assert conn.is_connected
            assert conn._needs_auth
        finally:
            pool.disconnect()

    def test_failed_auth_command_keeps_the_socket(self, request, user, connects):
        client = self._client(request, username=user, password="secret")
        try:
            client_id = client.client_id()

            with pytest.raises(AuthenticationError):
                client.execute_command("AUTH", user, "wrong")

            assert client.client_id() == client_id
            assert str_if_bytes(client.acl_whoami()) == user
            assert len(connects) == 1
        finally:
            client.close()

    def test_rejected_pubsub_auth_ends_the_subscriptions(self, request, r, user):
        client = self._client(request, username=user, password="secret", protocol=3)
        p = client.pubsub()
        try:
            p.subscribe("auth-error-channel")
            assert p.get_message(timeout=1)["type"] == "subscribe"
            listener = RegisterReAuthForPubSub()
            # As listen() sets it up for a streaming credential provider
            listener._connection = p.connection
            listener._connection_pool = client.connection_pool
            listener._client_type = ClientType.SYNC
            listener._connection_lock = p._lock
            listener._pubsub = weakref.ref(p)
            token = SimpleToken("wrong", -1, time.time() * 1000, {"oid": user})

            with pytest.raises(AuthenticationError):
                listener._re_auth(token)

            # The rejected AUTH closed the socket, so the server ends the
            # subscription
            assert not p.connection.is_connected
            deadline = time.monotonic() + 5
            while r.pubsub_numsub("auth-error-channel")[0][1] != 0:
                assert time.monotonic() < deadline
                time.sleep(0.01)

            # The next read reconnects and subscribes again
            assert p.get_message(timeout=1)["type"] == "subscribe"
            assert r.pubsub_numsub("auth-error-channel")[0][1] == 1
        finally:
            p.close()
            client.close()

    def test_pubsub_auth_closes_the_socket_when_its_health_check_fails(
        self, request, r, user
    ):
        """
        The AUTH send runs an overdue health check first. A PING that gets an
        auth error closes the subscribed socket too, so no handshake runs on it.
        """
        client = self._client(
            request,
            username=user,
            password="secret",
            protocol=3,
            health_check_interval=1,
        )
        p = client.pubsub()
        try:
            p.subscribe("auth-error-channel")
            assert p.get_message(timeout=1)["type"] == "subscribe"
            listener = RegisterReAuthForPubSub()
            # As listen() sets it up for a streaming credential provider
            listener._connection = p.connection
            listener._connection_pool = client.connection_pool
            listener._client_type = ClientType.SYNC
            listener._connection_lock = p._lock
            listener._pubsub = weakref.ref(p)
            token = SimpleToken("secret", -1, time.time() * 1000, {"oid": user})
            connection = p.connection

            def ping_gets_noauth():
                # As read_response does for the reply of an expired session
                connection._needs_auth = True
                raise AuthenticationError("NOAUTH Authentication required.")

            connection.next_health_check = 0
            with patch.object(connection, "_send_ping", side_effect=ping_gets_noauth):
                with pytest.raises(AuthenticationError):
                    listener._re_auth(token)

            assert not connection.is_connected
            deadline = time.monotonic() + 5
            while r.pubsub_numsub("auth-error-channel")[0][1] != 0:
                assert time.monotonic() < deadline
                time.sleep(0.01)

            # The next read reconnects and subscribes again
            assert p.get_message(timeout=1)["type"] == "subscribe"
            assert r.pubsub_numsub("auth-error-channel")[0][1] == 1
        finally:
            p.close()
            client.close()
