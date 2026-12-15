from logging import getLogger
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
    AsyncPushNotificationsParser,
    PushNotificationsParser,
    _AsyncRESPBase,
    _parse_float,
    _parse_int,
    _RESPBase,
)
from .socket import SERVER_CLOSED_CONNECTION_ERROR


class _RESP3Parser(_RESPBase, PushNotificationsParser):
    """RESP3 protocol implementation"""

    def __init__(self, socket_read_size):
        super().__init__(socket_read_size)
        self.pubsub_push_handler_func = self.handle_pubsub_push_response
        self.node_moving_push_handler_func = None
        self.maintenance_push_handler_func = None
        self.oss_cluster_maint_push_handler_func = None
        self.invalidation_push_handler_func = None

    def handle_pubsub_push_response(self, response):
        logger = getLogger("push_response")
        logger.debug("Push response: %s", response)
        return response

    def read_response(
        self,
        disable_decoding=False,
        push_request=False,
        timeout: Union[float, object] = SENTINEL,
    ):
        pos = self._buffer.get_pos() if self._buffer is not None else None
        try:
            result = self._read_response(
                disable_decoding=disable_decoding,
                push_request=push_request,
                timeout=timeout,
            )
        except RecursionError:
            # The reply nests deeper than the interpreter stack allows
            # parsing (the depth bound in _read_response is above the
            # recursion limit of a default process): report it as the
            # protocol error it is, not as a RecursionError.
            if self._buffer is not None:
                self._buffer.rewind(pos)
            self._auth_error = None
            raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED) from None
        except BaseException as e:
            if self._buffer is not None:
                self._buffer.rewind(pos)
            if self._auth_error is not None:
                if e is self._auth_error:
                    self._raise_auth_error_after_its_reply(
                        pos,
                        disable_decoding=disable_decoding,
                        push_request=push_request,
                        timeout=timeout,
                    )
                # Another error won, such as a signal between recording the
                # auth error and raising it: forget the auth error
                self._auth_error = None
            raise
        else:
            if self._buffer is not None:
                try:
                    self._buffer.purge()
                except AttributeError:
                    # Buffer may have been set to None by another thread after
                    # the check above; result is still valid so we don't raise
                    pass
            return result

    def _read_response(
        self,
        disable_decoding=False,
        push_request=False,
        timeout: Union[float, object] = SENTINEL,
        _depth: int = 0,
    ):
        while True:
            raw = self._buffer.readline(timeout=timeout)
            if not raw:
                raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)

            byte, response = raw[:1], raw[1:]

            # server returned an error
            if byte in (b"-", b"!"):
                if byte == b"!":
                    response = self._buffer.read(
                        _parse_int(response, raw), timeout=timeout
                    )
                response = response.decode("utf-8", errors="replace")
                error = self.parse_error(response)
                # An auth error keeps the socket: read_response reads the rest
                # of the reply, then raises it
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
            # null value
            elif byte == b"_":
                return None
            # int and big int values
            elif byte in (b":", b"("):
                return _parse_int(response, raw)
            # double value
            elif byte == b",":
                return _parse_float(response, raw)
            # bool value
            elif byte == b"#":
                return response == b"t"
            # bulk response
            elif byte == b"$":
                response = self._buffer.read(_parse_int(response, raw), timeout=timeout)
            # verbatim string response
            elif byte == b"=":
                response = self._buffer.read(
                    _parse_int(response, raw), timeout=timeout
                )[4:]
            # array response
            elif byte == b"*":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                response = [
                    self._read_response(
                        disable_decoding=disable_decoding,
                        timeout=timeout,
                        _depth=_depth + 1,
                    )
                    for _ in range(_parse_int(response, raw))
                ]
            # set response
            elif byte == b"~":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                # redis can return unhashable types (like dict) in a set,
                # so we return sets as list, all the time, for predictability
                response = [
                    self._read_response(
                        disable_decoding=disable_decoding,
                        timeout=timeout,
                        _depth=_depth + 1,
                    )
                    for _ in range(_parse_int(response, raw))
                ]
            # map response
            elif byte == b"%":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                # We cannot use a dict-comprehension to parse stream.
                # Evaluation order of key:val expression in dict comprehension only
                # became defined to be left-right in version 3.8
                resp_dict = {}
                for _ in range(_parse_int(response, raw)):
                    key = self._read_response(
                        disable_decoding=disable_decoding,
                        timeout=timeout,
                        _depth=_depth + 1,
                    )
                    resp_dict[key] = self._read_response(
                        disable_decoding=disable_decoding,
                        push_request=push_request,
                        timeout=timeout,
                        _depth=_depth + 1,
                    )
                response = resp_dict
            # push response
            elif byte == b">":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                response = [
                    self._read_response(
                        disable_decoding=disable_decoding,
                        push_request=push_request,
                        timeout=timeout,
                        _depth=_depth + 1,
                    )
                    for _ in range(_parse_int(response, raw))
                ]
                if self._reading_past_auth_error:
                    # The read this one repeats handled it already
                    continue
                response = self.handle_push_response(response)

                # if this is a push request return the push response
                if push_request:
                    return response

                # Otherwise read the reply the push interleaved with. Looping
                # instead of recursing keeps a burst of consecutive push frames
                # from growing the stack, and keeps `timeout`, the caller's bound
                # for this whole read, in force for the rest of the response.
                # A push handler may have disconnected, so check before reading on.
                if self._buffer is None:
                    raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)
                continue
            else:
                raise InvalidResponse(f"Protocol Error: {raw!r}")

            if isinstance(response, bytes) and disable_decoding is False:
                response = self.encoder.decode(response)

            return response


class _AsyncRESP3Parser(_AsyncRESPBase, AsyncPushNotificationsParser):
    def __init__(self, socket_read_size):
        super().__init__(socket_read_size)
        self.pubsub_push_handler_func = self.handle_pubsub_push_response
        self.invalidation_push_handler_func = None

    async def handle_pubsub_push_response(self, response):
        logger = getLogger("push_response")
        logger.debug("Push response: %s", response)
        return response

    async def read_response(
        self, disable_decoding: bool = False, push_request: bool = False
    ):
        if not self._connected:
            raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)
        if self._chunks:
            # augment parsing buffer with previously read data
            self._buffer += b"".join(self._chunks)
            self._chunks.clear()
        self._pos = 0
        try:
            response = await self._read_response(
                disable_decoding=disable_decoding, push_request=push_request
            )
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
                        disable_decoding=disable_decoding, push_request=push_request
                    )
                # Another error won, such as a cancellation between recording
                # the auth error and raising it: forget the auth error
                self._auth_error = None
            raise
        # Successfully parsing a response allows us to clear our parsing buffer
        self._clear()
        return response

    async def _read_response(
        self,
        disable_decoding: bool = False,
        push_request: bool = False,
        _depth: int = 0,
    ) -> Union[EncodableT, ResponseError, None]:
        while True:
            if not self._stream or not self.encoder:
                raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)
            raw = await self._readline()
            response: Any
            byte, response = raw[:1], raw[1:]

            # if byte not in (b"-", b"+", b":", b"$", b"*"):
            #     raise InvalidResponse(f"Protocol Error: {raw!r}")

            # server returned an error
            if byte in (b"-", b"!"):
                if byte == b"!":
                    response = await self._read(_parse_int(response, raw))
                response = response.decode("utf-8", errors="replace")
                error = self.parse_error(response)
                # An auth error keeps the socket: read_response reads the rest
                # of the reply, then raises it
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
            # null value
            elif byte == b"_":
                return None
            # int and big int values
            elif byte in (b":", b"("):
                return _parse_int(response, raw)
            # double value
            elif byte == b",":
                return _parse_float(response, raw)
            # bool value
            elif byte == b"#":
                return response == b"t"
            # bulk response
            elif byte == b"$":
                response = await self._read(_parse_int(response, raw))
            # verbatim string response
            elif byte == b"=":
                response = (await self._read(_parse_int(response, raw)))[4:]
            # array response
            elif byte == b"*":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                response = [
                    (
                        await self._read_response(
                            disable_decoding=disable_decoding, _depth=_depth + 1
                        )
                    )
                    for _ in range(_parse_int(response, raw))
                ]
            # set response
            elif byte == b"~":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                # redis can return unhashable types (like dict) in a set,
                # so we always convert to a list, to have predictable return types
                response = [
                    (
                        await self._read_response(
                            disable_decoding=disable_decoding, _depth=_depth + 1
                        )
                    )
                    for _ in range(_parse_int(response, raw))
                ]
            # map response
            elif byte == b"%":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                # We cannot use a dict-comprehension to parse stream.
                # Evaluation order of key:val expression in dict comprehension only
                # became defined to be left-right in version 3.8
                resp_dict = {}
                for _ in range(_parse_int(response, raw)):
                    key = await self._read_response(
                        disable_decoding=disable_decoding, _depth=_depth + 1
                    )
                    resp_dict[key] = await self._read_response(
                        disable_decoding=disable_decoding,
                        push_request=push_request,
                        _depth=_depth + 1,
                    )
                response = resp_dict
            # push response
            elif byte == b">":
                if _depth >= MAX_NESTING_DEPTH:
                    raise InvalidResponse(MAX_NESTING_DEPTH_EXCEEDED)
                response = [
                    (
                        await self._read_response(
                            disable_decoding=disable_decoding,
                            push_request=push_request,
                            _depth=_depth + 1,
                        )
                    )
                    for _ in range(_parse_int(response, raw))
                ]
                if self._reading_past_auth_error:
                    # The read this one repeats handled it already
                    continue
                response = await self.handle_push_response(response)
                if push_request:
                    return response
                # Otherwise read the reply the push interleaved with. Looping
                # instead of recursing keeps a burst of consecutive push frames
                # from growing the stack.
                # A push handler may have disconnected, so check before reading on.
                if not self._connected:
                    raise ConnectionError(SERVER_CLOSED_CONNECTION_ERROR)
                continue
            else:
                raise InvalidResponse(f"Protocol Error: {raw!r}")

            if isinstance(response, bytes) and disable_decoding is False:
                response = self.encoder.decode(response)
            return response
