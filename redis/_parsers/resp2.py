from typing import Any, Union

from ..exceptions import (
    _AUTH_ERRORS,
    ConnectionError,
    InvalidResponse,
    ResponseError,
)
from ..typing import EncodableT
from ..utils import SENTINEL
from .base import (
    MAX_NESTING_DEPTH,
    MAX_NESTING_DEPTH_EXCEEDED,
    _AsyncRESPBase,
    _parse_int,
    _RESPBase,
)
from .socket import SERVER_CLOSED_CONNECTION_ERROR


class _RESP2Parser(_RESPBase):
    """RESP2 protocol implementation"""

    def read_response(
        self, disable_decoding=False, timeout: Union[float, object] = SENTINEL
    ):
        pos = self._buffer.get_pos() if self._buffer else None
        try:
            result = self._read_response(
                disable_decoding=disable_decoding, timeout=timeout
            )
        except RecursionError:
            # The reply nests deeper than the interpreter stack allows
            # parsing (the depth bound in _read_response is above the
            # recursion limit of a default process): report it as the
            # protocol error it is, not as a RecursionError.
            if self._buffer:
                self._buffer.rewind(pos)
            self._auth_error = None
            raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED) from None
        except BaseException as e:
            if self._buffer:
                self._buffer.rewind(pos)
            if self._auth_error is not None:
                if e is self._auth_error:
                    self._raise_auth_error_after_its_reply(
                        pos, disable_decoding=disable_decoding, timeout=timeout
                    )
                # Another error won, such as a signal between recording the
                # auth error and raising it: forget the auth error
                self._auth_error = None
            raise
        else:
            self._buffer.purge()
            return result

    def _read_response(
        self,
        disable_decoding=False,
        timeout: Union[float, object] = SENTINEL,
        _depth: int = 0,
    ):
        raw = self._buffer.readline(timeout=timeout)
        if not raw:
            raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)

        byte, response = raw[:1], raw[1:]

        # server returned an error
        if byte == b"-":
            response = response.decode("utf-8", errors="replace")
            error = self.parse_error(response)
            # An auth error keeps the socket: read_response reads the rest of
            # the reply, then raises it
            if isinstance(error, _AUTH_ERRORS):
                if self._reading_past_auth_error:
                    return error
                self._auth_error = error
                raise error
            # if the error is a ConnectionError, raise immediately so the user
            # is notified
            if isinstance(error, ConnectionError):
                raise error
            # otherwise, we're dealing with a ResponseError that might belong
            # inside a pipeline response. the connection's read_response()
            # and/or the pipeline's execute() will raise this error if
            # necessary, so just return the exception instance here.
            return error
        # single value
        elif byte == b"+":
            pass
        # int value
        elif byte == b":":
            return _parse_int(response, raw)
        # bulk response
        elif byte == b"$" and response == b"-1":
            return None
        elif byte == b"$":
            response = self._buffer.read(_parse_int(response, raw), timeout=timeout)
        # multi-bulk response
        elif byte == b"*" and response == b"-1":
            return None
        elif byte == b"*":
            if _depth >= MAX_NESTING_DEPTH:
                raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
            response = [
                self._read_response(
                    disable_decoding=disable_decoding,
                    timeout=timeout,
                    _depth=_depth + 1,
                )
                for i in range(_parse_int(response, raw))
            ]
        else:
            raise InvalidResponse(f"Protocol Error: {raw!r}")

        if disable_decoding is False:
            response = self.encoder.decode(response)
        return response


class _AsyncRESP2Parser(_AsyncRESPBase):
    """Async class for the RESP2 protocol"""

    async def read_response(self, disable_decoding: bool = False):
        if not self._connected:
            raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)
        if self._chunks:
            # augment parsing buffer with previously read data
            self._buffer += b"".join(self._chunks)
            self._chunks.clear()
        self._pos = 0
        try:
            response = await self._read_response(disable_decoding=disable_decoding)
        except RecursionError:
            # The reply nests deeper than the interpreter stack allows
            # parsing (the depth bound in _read_response is above the
            # recursion limit of a default process): report it as the
            # protocol error it is, not as a RecursionError.
            self._auth_error = None
            raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED) from None
        except BaseException as e:
            if self._auth_error is not None:
                if e is self._auth_error:
                    await self._raise_auth_error_after_its_reply(
                        disable_decoding=disable_decoding
                    )
                # Another error won, such as a cancellation between recording
                # the auth error and raising it: forget the auth error
                self._auth_error = None
            raise
        # Successfully parsing a response allows us to clear our parsing buffer
        self._clear()
        return response

    async def _read_response(
        self, disable_decoding: bool = False, _depth: int = 0
    ) -> Union[EncodableT, ResponseError, None]:
        raw = await self._readline()
        response: Any
        byte, response = raw[:1], raw[1:]

        # server returned an error
        if byte == b"-":
            response = response.decode("utf-8", errors="replace")
            error = self.parse_error(response)
            # An auth error keeps the socket: read_response reads the rest of
            # the reply, then raises it
            if isinstance(error, _AUTH_ERRORS):
                if self._reading_past_auth_error:
                    return error
                self._auth_error = error
                raise error
            # if the error is a ConnectionError, raise immediately so the user
            # is notified
            if isinstance(error, ConnectionError):
                self._clear()  # Successful parse
                raise error
            # otherwise, we're dealing with a ResponseError that might belong
            # inside a pipeline response. the connection's read_response()
            # and/or the pipeline's execute() will raise this error if
            # necessary, so just return the exception instance here.
            return error
        # single value
        elif byte == b"+":
            pass
        # int value
        elif byte == b":":
            return _parse_int(response, raw)
        # bulk response
        elif byte == b"$" and response == b"-1":
            return None
        elif byte == b"$":
            response = await self._read(_parse_int(response, raw))
        # multi-bulk response
        elif byte == b"*" and response == b"-1":
            return None
        elif byte == b"*":
            if _depth >= MAX_NESTING_DEPTH:
                raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
            response = [
                (await self._read_response(disable_decoding, _depth=_depth + 1))
                for _ in range(_parse_int(response, raw))  # noqa
            ]
        else:
            raise InvalidResponse(f"Protocol Error: {raw!r}")

        if disable_decoding is False:
            response = self.encoder.decode(response)
        return response
