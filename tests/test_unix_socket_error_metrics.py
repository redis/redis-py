import socket
from unittest.mock import AsyncMock, Mock, patch

import pytest

from redis.asyncio.connection import (
    Connection as AsyncConnection,
    UnixDomainSocketConnection as AsyncUnixDomainSocketConnection,
)
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.connection import Connection, UnixDomainSocketConnection
from redis.exceptions import ConnectionError, TimeoutError
from redis.observability.metrics import CloseReason
from redis.retry import Retry


@pytest.mark.parametrize("connection_class", [Connection, UnixDomainSocketConnection])
def test_connect_timeout_records_error(connection_class):
    connection = connection_class()
    connection._connect = Mock(side_effect=socket.timeout())

    with patch("redis.connection.record_error_count") as record_error:
        with pytest.raises(TimeoutError, match="Timeout connecting to server"):
            connection.connect_check_health(retry_socket_connect=False)

    connection._connect.assert_called_once()
    recorded = record_error.call_args.kwargs
    assert recorded["server_address"] == getattr(connection, "host", None)
    assert recorded["server_port"] == getattr(connection, "port", None)
    assert recorded["network_peer_address"] == getattr(connection, "host", None)
    assert recorded["network_peer_port"] == getattr(connection, "port", None)
    assert isinstance(recorded["error_type"], TimeoutError)
    assert recorded["retry_attempts"] == 0


@pytest.mark.parametrize("connection_class", [Connection, UnixDomainSocketConnection])
@pytest.mark.parametrize("health_check_failed", [False, True])
def test_disconnect_records_error_and_closes_connection(
    connection_class, health_check_failed
):
    connection = connection_class(retry=Retry(NoBackoff(), 1))
    connection._sock = sock = Mock()
    error = ConnectionError("connection failed")

    with (
        patch("redis.connection.record_error_count") as record_error,
        patch("redis.connection.record_connection_closed") as record_closed,
    ):
        connection.disconnect(
            error=error, failure_count=2, health_check_failed=health_check_failed
        )

    sock.shutdown.assert_called_once()
    sock.close.assert_called_once()
    assert connection._sock is None
    recorded = record_error.call_args.kwargs
    assert recorded["server_address"] == getattr(connection, "host", None)
    assert recorded["server_port"] == getattr(connection, "port", None)
    assert recorded["network_peer_address"] == getattr(connection, "host", None)
    assert recorded["network_peer_port"] == getattr(connection, "port", None)
    assert recorded["error_type"] is error
    assert recorded["retry_attempts"] == 2
    record_closed.assert_called_once_with(
        close_reason=(
            CloseReason.HEALTHCHECK_FAILED if health_check_failed else CloseReason.ERROR
        ),
        error_type=error,
        otel_config=connection.otel_config,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "connection_class", [AsyncConnection, AsyncUnixDomainSocketConnection]
)
async def test_async_connect_timeout_records_error(connection_class):
    connection = connection_class()
    connection._connect = AsyncMock(side_effect=socket.timeout())

    with patch(
        "redis.asyncio.connection.record_error_count", new_callable=AsyncMock
    ) as record_error:
        with pytest.raises(TimeoutError, match="Timeout connecting to server"):
            await connection.connect_check_health(retry_socket_connect=False)

    connection._connect.assert_awaited_once()
    recorded = record_error.call_args.kwargs
    assert recorded["server_address"] == getattr(connection, "host", None)
    assert recorded["server_port"] == getattr(connection, "port", None)
    assert recorded["network_peer_address"] == getattr(connection, "host", None)
    assert recorded["network_peer_port"] == getattr(connection, "port", None)
    assert isinstance(recorded["error_type"], TimeoutError)
    assert recorded["retry_attempts"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "connection_class", [AsyncConnection, AsyncUnixDomainSocketConnection]
)
@pytest.mark.parametrize("health_check_failed", [False, True])
async def test_async_disconnect_records_error_and_closes_connection(
    connection_class, health_check_failed
):
    connection = connection_class(retry=AsyncRetry(NoBackoff(), 1))
    connection._reader = Mock()
    connection._writer = writer = Mock()
    writer.wait_closed = AsyncMock()
    error = ConnectionError("connection failed")

    with (
        patch(
            "redis.asyncio.connection.record_error_count", new_callable=AsyncMock
        ) as record_error,
        patch(
            "redis.asyncio.connection.record_connection_closed", new_callable=AsyncMock
        ) as record_closed,
    ):
        await connection.disconnect(
            error=error, failure_count=2, health_check_failed=health_check_failed
        )

    writer.close.assert_called_once()
    writer.wait_closed.assert_awaited_once()
    assert connection._writer is None
    recorded = record_error.call_args.kwargs
    assert recorded["server_address"] == getattr(connection, "host", None)
    assert recorded["server_port"] == getattr(connection, "port", None)
    assert recorded["network_peer_address"] == getattr(connection, "host", None)
    assert recorded["network_peer_port"] == getattr(connection, "port", None)
    assert recorded["error_type"] is error
    assert recorded["retry_attempts"] == 2
    record_closed.assert_awaited_once_with(
        close_reason=(
            CloseReason.HEALTHCHECK_FAILED if health_check_failed else CloseReason.ERROR
        ),
        error_type=error,
        otel_config=connection.otel_config,
    )
