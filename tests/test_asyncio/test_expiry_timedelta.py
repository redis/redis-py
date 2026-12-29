"""Async mirror of ``tests/test_expiry_timedelta.py``.

``AsyncCoreCommands`` inherits ``expire``, ``setex``, ``hexpire`` and ``sexpire``
from ``CoreCommands``, so awaiting them on the async client must send the same
millisecond command for a sub-second timedelta. These tests patch
``execute_command`` on a real ``redis.asyncio.Redis`` client, so they do not
need a live Redis server.
"""

from datetime import timedelta
from unittest.mock import AsyncMock, patch

import pytest

import redis.asyncio as redis


_EXTRA = {"setex": ("v",), "hexpire": ("f",), "sexpire": ("m",)}

_SECONDS = {
    "expire": ("EXPIRE", "k", 10),
    "setex": ("SETEX", "k", 10, "v"),
    "hexpire": ("HEXPIRE", "k", 10, "FIELDS", 1, "f"),
    "sexpire": ("SEXPIRE", "k", 10, "MEMBERS", 1, "m"),
}

_MILLISECONDS = {
    "expire": ("PEXPIRE", "k", 1500),
    "setex": ("PSETEX", "k", 1500, "v"),
    "hexpire": ("HPEXPIRE", "k", 1500, "FIELDS", 1, "f"),
    "sexpire": ("SPEXPIRE", "k", 1500, "MEMBERS", 1, "m"),
}


def _with_amount(command, amount):
    return command[:2] + (amount,) + command[3:]


async def _call(client, method, time, **flags):
    extra = _EXTRA.get(method, ())
    return await getattr(client, method)("k", time, *extra, **flags)


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
async def test_whole_timedelta_keeps_seconds_command(method):
    client = redis.Redis()
    with patch.object(
        client, "execute_command", new=AsyncMock(return_value=True)
    ) as cmd:
        assert await _call(client, method, timedelta(seconds=10)) is True
    cmd.assert_awaited_once_with(*_SECONDS[method])


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
async def test_fractional_timedelta_uses_millisecond_command(method):
    client = redis.Redis()
    with patch.object(
        client, "execute_command", new=AsyncMock(return_value=True)
    ) as cmd:
        await _call(client, method, timedelta(seconds=1, milliseconds=500))
        await _call(client, method, timedelta(milliseconds=500))
        await _call(client, method, timedelta(microseconds=500))
    assert [call.args for call in cmd.await_args_list] == [
        _MILLISECONDS[method],
        _with_amount(_MILLISECONDS[method], 500),
        _with_amount(_MILLISECONDS[method], 1),
    ]


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "hexpire", "sexpire"])
@pytest.mark.parametrize("flag", ["nx", "xx", "gt", "lt"])
async def test_fractional_timedelta_forwards_expire_flags(method, flag):
    client = redis.Redis()
    with patch.object(
        client, "execute_command", new=AsyncMock(return_value=True)
    ) as cmd:
        await _call(
            client, method, timedelta(seconds=1, milliseconds=500), **{flag: True}
        )
    cmd.assert_awaited_once_with(
        *_MILLISECONDS[method][:3], flag.upper(), *_MILLISECONDS[method][3:]
    )


@pytest.mark.fixed_client
async def test_set_fractional_ex_timedelta_uses_px():
    client = redis.Redis()
    with patch.object(
        client, "execute_command", new=AsyncMock(return_value=True)
    ) as cmd:
        await client.set("k", "v", ex=timedelta(seconds=10))
        await client.set("k", "v", ex=timedelta(milliseconds=500))
        await client.set("k", "v", ex=timedelta(microseconds=500))
    assert [call.args for call in cmd.await_args_list] == [
        ("SET", "k", "v", "EX", 10),
        ("SET", "k", "v", "PX", 500),
        ("SET", "k", "v", "PX", 1),
    ]
