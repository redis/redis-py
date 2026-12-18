import socket
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from redis._parsers import Encoder, _HiredisParser, _RESP2Parser, _RESP3Parser
from redis._parsers.base import BaseParser
from redis.backoff import NoBackoff
from redis.client import Redis
from redis.exceptions import (
    AuthenticationError,
    ExternalAuthProviderError,
    ResponseError,
)
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.retry import Retry
from redis.utils import HIREDIS_AVAILABLE


class MockSocket:
    """Mock socket that simulates Redis protocol responses."""

    def __init__(self):
        self.sent_data = []
        self.closed = False
        self.pending_responses = []

    def connect(self, address):
        pass

    def send(self, data):
        """Simulate sending data to Redis."""
        if self.closed:
            raise ConnectionError("Socket is closed")
        self.sent_data.append(data)

        # Analyze the command and prepare appropriate response
        if b"HELLO" in data:
            response = b"%7\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$5\r\n7.4.0\r\n$5\r\nproto\r\n:3\r\n$2\r\nid\r\n:1\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n$4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n"
            self.pending_responses.append(response)
        elif b"SET" in data:
            response = b"+OK\r\n"
            self.pending_responses.append(response)
        elif b"GET" in data:
            # Extract key and provide appropriate response
            if b"hello" in data:
                response = b"$5\r\nworld\r\n"
                self.pending_responses.append(response)
            # Handle specific keys used in tests
            elif b"ldap_error" in data:
                self.pending_responses.append(b"-ERR problem with LDAP service\r\n")
            elif b"entraid_error" in data:
                self.pending_responses.append(b"-ERR problem with ENTRAID service\r\n")
            else:
                self.pending_responses.append(b"$-1\r\n")  # NULL response
        else:
            self.pending_responses.append(b"+OK\r\n")  # Default response

        return len(data)

    def sendall(self, data):
        """Simulate sending all data to Redis."""
        return self.send(data)

    def recv(self, bufsize):
        """Simulate receiving data from Redis."""
        if self.closed:
            raise ConnectionError("Socket is closed")

        # Use pending responses that were prepared when commands were sent
        if self.pending_responses:
            response = self.pending_responses.pop(0)
            return response[:bufsize]  # Respect buffer size
        else:
            # No data available - this should block or raise an exception
            # For can_read checks, we should indicate no data is available
            import errno

            raise BlockingIOError(errno.EAGAIN, "Resource temporarily unavailable")

    def recv_into(self, buffer, nbytes=0):
        """
        Receive data from Redis and write it into the provided buffer.
        Returns the number of bytes written.

        This method is used by the hiredis parser for efficient data reading.
        """
        if self.closed:
            raise ConnectionError("Socket is closed")

        # Use pending responses that were prepared when commands were sent
        if self.pending_responses:
            response = self.pending_responses.pop(0)

            # Determine how many bytes to write
            if nbytes == 0:
                nbytes = len(buffer)

            # Write data into the buffer (up to nbytes or response length)
            bytes_to_write = min(len(response), nbytes, len(buffer))
            buffer[:bytes_to_write] = response[:bytes_to_write]

            return bytes_to_write
        else:
            # No data available - this should block or raise an exception
            # For can_read checks, we should indicate no data is available
            import errno

            raise BlockingIOError(errno.EAGAIN, "Resource temporarily unavailable")

    def fileno(self):
        """Return a fake file descriptor for select/poll operations."""
        return 1  # Fake file descriptor

    def close(self):
        """Simulate closing the socket."""
        self.closed = True
        self.address = None
        self.timeout = None

    def settimeout(self, timeout):
        pass

    def setsockopt(self, level, optname, value):
        pass

    def setblocking(self, blocking):
        pass

    def shutdown(self, how):
        pass


@pytest.mark.fixed_client
@pytest.mark.parametrize(
    "response, status_code",
    [
        (
            "WRONGTYPE Operation against a key holding the wrong kind of value",
            "WRONGTYPE",
        ),
        ("NOGROUP No such key 'k' or consumer group 'g'", "NOGROUP"),
        ("BUSYGROUP Consumer Group name already exists", "BUSYGROUP"),
        ("SEARCH_SYNTAX Parsing/Syntax error for query string", "SEARCH_SYNTAX"),
        (
            "SEARCH_FLEX_SEARCH_NOCONTENT_OR_RETURN_0_REQUIRED NOCONTENT or RETURN 0",
            "SEARCH_FLEX_SEARCH_NOCONTENT_OR_RETURN_0_REQUIRED",
        ),
        ("Cursor not found, id: 42", None),
        ("Syntax error at offset 3 near foo", None),
        ("X" * 65 + " is too long to be an error code", None),
    ],
)
def test_unmapped_response_error_status_code(response, status_code):
    error = BaseParser.parse_error(response)

    assert type(error) is ResponseError
    assert str(error) == response
    assert error.status_code == status_code


@pytest.mark.fixed_client
class TestErrorParsing:
    def setup_method(self):
        """Set up test fixtures with mocked sockets."""
        self.mock_sockets = []
        self.original_socket = socket.socket

        # Mock socket creation to return our mock sockets
        def mock_socket_factory(*args, **kwargs):
            mock_sock = MockSocket()
            self.mock_sockets.append(mock_sock)
            return mock_sock

        self.socket_patcher = patch("socket.socket", side_effect=mock_socket_factory)
        self.socket_patcher.start()

        # Mock select.select to simulate data availability for reading
        def mock_select(rlist, wlist, xlist, timeout=0):
            # Check if any of the sockets in rlist have data available
            ready_sockets = []
            for sock in rlist:
                if hasattr(sock, "connected") and sock.connected and not sock.closed:
                    # Only return socket as ready if it actually has data to read
                    if hasattr(sock, "pending_responses") and sock.pending_responses:
                        ready_sockets.append(sock)
                    # Don't return socket as ready just because it received commands
                    # Only when there are actual responses available
            return (ready_sockets, [], [])

        self.select_patcher = patch("select.select", side_effect=mock_select)
        self.select_patcher.start()

    def teardown_method(self):
        """Clean up test fixtures."""
        self.socket_patcher.stop()
        self.select_patcher.stop()

    @pytest.mark.parametrize("key", ["ldap_error", "entraid_error"])
    @pytest.mark.parametrize("protocol_version", [2, 3])
    def test_external_auth_provider_error(self, protocol_version, key):
        # ExternalAuthProviderError subclasses ConnectionError, so skip the retries
        client = Redis(
            protocol=protocol_version,
            retry=Retry(NoBackoff(), 0),
        )
        client.set("hello", "world")

        with pytest.raises(ExternalAuthProviderError):
            client.get(key)
        # Treated as an auth error: the connection keeps its socket
        [conn] = client.connection_pool._available_connections
        assert conn._sock is not None
        assert conn._needs_auth


_PYTHON_PARSERS = [_RESP2Parser, _RESP3Parser]
_ALL_PARSERS = _PYTHON_PARSERS + [
    pytest.param(
        _HiredisParser,
        marks=pytest.mark.skipif(
            not HIREDIS_AVAILABLE, reason="hiredis is not installed"
        ),
    )
]


@pytest.mark.fixed_client
class TestConnectionErrorRepliesLeaveTheSocketInSync:
    """
    An auth error keeps the socket, so the parser must move past the whole
    reply that carried it: the next read gets the next reply.
    """

    @pytest.fixture
    def parser_and_server(self, request):
        client_sock, server_sock = socket.socketpair()
        connection = SimpleNamespace(
            _sock=client_sock,
            socket_timeout=1,
            encoder=Encoder("utf-8", "strict", False),
        )
        parser = request.param(socket_read_size=65536)
        parser.on_connect(connection)
        yield parser, server_sock
        parser.on_disconnect()
        client_sock.close()
        server_sock.close()

    @pytest.mark.parametrize("parser_and_server", _ALL_PARSERS, indirect=True)
    def test_top_level_auth_error(self, parser_and_server):
        parser, server = parser_and_server
        server.sendall(b"-WRONGPASS invalid username-password pair\r\n+PONG\r\n")

        with pytest.raises(AuthenticationError):
            parser.read_response()
        assert parser.read_response() == b"PONG"

    @pytest.mark.parametrize("parser_and_server", _PYTHON_PARSERS, indirect=True)
    def test_external_auth_provider_error_in_an_array(self, parser_and_server):
        # It is treated as an auth error, so it is read past too
        parser, server = parser_and_server
        server.sendall(b"*2\r\n+OK\r\n-ERR problem with ENTRAID service\r\n+PONG\r\n")

        with pytest.raises(ExternalAuthProviderError):
            parser.read_response()
        assert parser.read_response() == b"PONG"

    @pytest.mark.parametrize("parser_and_server", _ALL_PARSERS, indirect=True)
    def test_auth_error_first_in_an_array(self, parser_and_server):
        parser, server = parser_and_server
        server.sendall(b"*2\r\n-WRONGPASS invalid\r\n+OK\r\n+PONG\r\n")

        with pytest.raises(AuthenticationError):
            parser.read_response()
        assert parser.read_response() == b"PONG"

    @pytest.mark.parametrize("parser_and_server", _PYTHON_PARSERS, indirect=True)
    def test_auth_error_later_in_an_array(self, parser_and_server):
        # As in the EXEC reply of a transaction that queued an AUTH
        parser, server = parser_and_server
        server.sendall(b"*3\r\n+OK\r\n-WRONGPASS invalid\r\n:1\r\n+PONG\r\n")

        with pytest.raises(AuthenticationError):
            parser.read_response()
        assert parser.read_response() == b"PONG"

    @pytest.mark.parametrize("parser_and_server", _PYTHON_PARSERS, indirect=True)
    def test_interrupted_reply_is_read_again_from_its_start(self, parser_and_server):
        parser, server = parser_and_server
        server.sendall(b"*2\r\n-WRONGPASS invalid\r\n")

        with pytest.raises((RedisTimeoutError, socket.timeout)):
            parser.read_response(timeout=0.05)

        server.sendall(b"+OK\r\n+PONG\r\n")
        with pytest.raises(AuthenticationError):
            parser.read_response()
        assert parser.read_response() == b"PONG"

    @pytest.mark.parametrize("parser_and_server", _ALL_PARSERS, indirect=True)
    def test_on_connect_with_the_same_socket_keeps_the_read_data(
        self, parser_and_server
    ):
        # The handshake runs again on the same socket after an auth error
        parser, server = parser_and_server
        server.sendall(b"+FIRST\r\n+SECOND\r\n")
        assert parser.read_response() == b"FIRST"

        parser.on_connect(
            SimpleNamespace(
                _sock=parser._sock,
                socket_timeout=1,
                encoder=Encoder("utf-8", "strict", False),
            )
        )

        assert parser.read_response() == b"SECOND"

    @pytest.mark.parametrize("parser_and_server", [_RESP3Parser], indirect=True)
    def test_push_before_the_reply_is_handled_once(self, parser_and_server):
        # The rest of the reply is read again, but its push frames are not
        # handled again
        parser, server = parser_and_server
        handled = []
        parser.set_invalidation_push_handler(handled.append)
        server.sendall(
            b">2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nkey\r\n"
            b"*2\r\n+OK\r\n-WRONGPASS invalid\r\n+PONG\r\n"
        )

        with pytest.raises(AuthenticationError):
            parser.read_response()
        assert parser.read_response() == b"PONG"
        assert len(handled) == 1

    @pytest.mark.parametrize("parser_and_server", _PYTHON_PARSERS, indirect=True)
    def test_another_error_than_the_recorded_auth_error_wins(self, parser_and_server):
        # A signal between recording the auth error and raising it must
        # propagate, and must not leave the auth error for a later read
        parser, server = parser_and_server
        read_reply = parser._read_response

        def interrupted(*args, **kwargs):
            parser._auth_error = AuthenticationError("WRONGPASS")
            raise KeyboardInterrupt

        parser._read_response = interrupted
        with pytest.raises(KeyboardInterrupt):
            parser.read_response()
        assert parser._auth_error is None

        parser._read_response = read_reply
        server.sendall(b"+PONG\r\n")
        assert parser.read_response() == b"PONG"

    @pytest.mark.parametrize("parser_and_server", _PYTHON_PARSERS, indirect=True)
    @pytest.mark.parametrize("payload", [b"$-2\r\n", b"$-7\r\n", b"*-2\r\n"])
    def test_negative_length_raises_invalid_response(self, parser_and_server, payload):
        from redis.exceptions import InvalidResponse

        parser, server = parser_and_server
        server.sendall(payload)
        with pytest.raises(InvalidResponse):
            parser.read_response()

    @pytest.mark.parametrize(
        "parser_and_server", [_RESP3Parser], indirect=True
    )
    def test_resp3_null_bulk_and_array_do_not_desync(self, parser_and_server):
        parser, server = parser_and_server
        server.sendall(b"$-1\r\n*-1\r\n+OK\r\n")
        assert parser.read_response() is None
        assert parser.read_response() is None
        assert parser.read_response() == b"OK"

    @pytest.mark.parametrize("parser_and_server", [_RESP3Parser], indirect=True)
    @pytest.mark.parametrize(
        "payload", [b"=-1\r\n", b"~-1\r\n", b"%-1\r\n", b"!-1\r\n", b">-1\r\n"]
    )
    def test_resp3_negative_length_frames_raise_invalid_response(
        self, parser_and_server, payload
    ):
        from redis.exceptions import InvalidResponse

        parser, server = parser_and_server
        server.sendall(payload)
        with pytest.raises(InvalidResponse):
            parser.read_response()

    def test_async_parsers_negative_length_and_resp3_nulls(self):
        import asyncio
        import io
        from redis._parsers import _AsyncRESP2Parser, _AsyncRESP3Parser
        from redis.exceptions import InvalidResponse

        class _FakeStreamReader:
            def __init__(self, data: bytes):
                self._buf = io.BytesIO(data)

            async def read(self, n: int) -> bytes:
                return self._buf.read(n)

            async def readline(self) -> bytes:
                return self._buf.readline()

        def _make_parser(parser_cls, payload: bytes):
            parser = parser_cls(65536)
            parser.encoder = Encoder("utf-8", "strict", False)
            parser._stream = _FakeStreamReader(payload)
            parser._connected = True
            return parser

        async def _run():
            # RESP3 $-1 and *-1 must return None without desyncing the stream
            resp3 = _make_parser(_AsyncRESP3Parser, b"$-1\r\n*-1\r\n+OK\r\n")
            assert await resp3.read_response() is None
            assert await resp3.read_response() is None
            assert await resp3.read_response() == b"OK"

            # Negative lengths must raise InvalidResponse instead of moving _pos backwards
            for parser_cls in (_AsyncRESP2Parser, _AsyncRESP3Parser):
                for payload in (b"$-2\r\n", b"*1000000\r\n$-7\r\n", b"*-2\r\n"):
                    with pytest.raises(InvalidResponse):
                        await _make_parser(parser_cls, payload).read_response()

            for payload in (
                b"=-1\r\n",
                b"~-1\r\n",
                b"%-1\r\n",
                b"!-1\r\n",
                b">-1\r\n",
            ):
                with pytest.raises(InvalidResponse):
                    await _make_parser(_AsyncRESP3Parser, payload).read_response()

        asyncio.run(_run())
