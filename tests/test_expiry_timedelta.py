"""Sub-second timedeltas must not be truncated to whole seconds.

``expire``, ``setex``, ``hexpire`` and ``sexpire`` used ``int(total_seconds())``.
A 500 ms timedelta became ``0``, and 1.5 seconds became 1. The millisecond
commands already keep the fraction. ``SET`` / ``GETEX`` and the other callers of
``extract_expire_flags`` had the same truncation on ``ex``. These tests call the
command methods on a fake client, so they do not need a live Redis server.
"""

from datetime import timedelta

import pytest

from redis.commands.core import CoreCommands


class _Recorder(CoreCommands):
    def __init__(self):
        self.calls = []

    def execute_command(self, *args, **kwargs):
        self.calls.append(args)
        return True


_EXTRA = {"setex": ("v",), "hexpire": ("f",), "sexpire": ("m",)}

_WHOLE = {
    "expire": ("EXPIRE", "k", 10),
    "setex": ("SETEX", "k", 10, "v"),
    "hexpire": ("HEXPIRE", "k", 10, "FIELDS", 1, "f"),
    "sexpire": ("SEXPIRE", "k", 10, "MEMBERS", 1, "m"),
}

_FRACTIONAL = {
    "expire": ("PEXPIRE", "k", 1500),
    "setex": ("PSETEX", "k", 1500, "v"),
    "hexpire": ("HPEXPIRE", "k", 1500, "FIELDS", 1, "f"),
    "sexpire": ("SPEXPIRE", "k", 1500, "MEMBERS", 1, "m"),
}

_SUB_MS = {
    "expire": ("PEXPIRE", "k", 1),
    "setex": ("PSETEX", "k", 1, "v"),
    "hexpire": ("HPEXPIRE", "k", 1, "FIELDS", 1, "f"),
    "sexpire": ("SPEXPIRE", "k", 1, "MEMBERS", 1, "m"),
}

_ZERO = {
    "expire": ("EXPIRE", "k", 0),
    "setex": ("SETEX", "k", 0, "v"),
    "hexpire": ("HEXPIRE", "k", 0, "FIELDS", 1, "f"),
    "sexpire": ("SEXPIRE", "k", 0, "MEMBERS", 1, "m"),
}

_NEGATIVE_WHOLE = {
    "expire": ("EXPIRE", "k", -10),
    "setex": ("SETEX", "k", -10, "v"),
    "hexpire": ("HEXPIRE", "k", -10, "FIELDS", 1, "f"),
    "sexpire": ("SEXPIRE", "k", -10, "MEMBERS", 1, "m"),
}

_NEGATIVE_FRACTIONAL = {
    "expire": ("PEXPIRE", "k", -1500),
    "setex": ("PSETEX", "k", -1500, "v"),
    "hexpire": ("HPEXPIRE", "k", -1500, "FIELDS", 1, "f"),
    "sexpire": ("SPEXPIRE", "k", -1500, "MEMBERS", 1, "m"),
}

_INT = {
    "expire": ("EXPIRE", "k", 10),
    "setex": ("SETEX", "k", 10, "v"),
    "hexpire": ("HEXPIRE", "k", 10, "FIELDS", 1, "f"),
    "sexpire": ("SEXPIRE", "k", 10, "MEMBERS", 1, "m"),
}

_FLAG_COMMANDS = {
    "expire": ("PEXPIRE", "k", 1500),
    "hexpire": ("HPEXPIRE", "k", 1500),
    "sexpire": ("SPEXPIRE", "k", 1500),
}

_FLAG_TAIL = {
    "expire": (),
    "hexpire": ("FIELDS", 1, "f"),
    "sexpire": ("MEMBERS", 1, "m"),
}


def _call(client, method, time, **flags):
    extra = _EXTRA.get(method, ())
    getattr(client, method)("k", time, *extra, **flags)


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
def test_fractional_timedelta_uses_millisecond_expiry(method):
    client = _Recorder()

    _call(client, method, timedelta(seconds=10))
    _call(client, method, timedelta(seconds=1, milliseconds=500))
    _call(client, method, timedelta(milliseconds=500))

    assert client.calls[0] == _WHOLE[method]
    assert client.calls[1] == _FRACTIONAL[method]
    assert client.calls[2][0] == _FRACTIONAL[method][0]
    assert client.calls[2][2] == 500


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
def test_timedelta_zero_stays_on_seconds_command(method):
    client = _Recorder()
    _call(client, method, timedelta(0))
    assert client.calls == [_ZERO[method]]


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
def test_negative_whole_timedelta_stays_on_seconds_command(method):
    client = _Recorder()
    _call(client, method, timedelta(seconds=-10))
    assert client.calls == [_NEGATIVE_WHOLE[method]]


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
def test_negative_fractional_timedelta_uses_millisecond_expiry(method):
    client = _Recorder()
    _call(client, method, timedelta(seconds=-1, milliseconds=-500))
    assert client.calls == [_NEGATIVE_FRACTIONAL[method]]


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
def test_sub_millisecond_timedelta_clamps_to_one_millisecond(method):
    client = _Recorder()
    _call(client, method, timedelta(microseconds=500))
    assert client.calls == [_SUB_MS[method]]


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "setex", "hexpire", "sexpire"])
def test_int_expiry_is_unchanged(method):
    client = _Recorder()
    _call(client, method, 10)
    assert client.calls == [_INT[method]]


@pytest.mark.fixed_client
@pytest.mark.parametrize("method", ["expire", "hexpire", "sexpire"])
@pytest.mark.parametrize("flag", ["nx", "xx", "gt", "lt"])
def test_fractional_timedelta_forwards_expire_flags(method, flag):
    client = _Recorder()
    _call(client, method, timedelta(seconds=1, milliseconds=500), **{flag: True})
    expected = (*_FLAG_COMMANDS[method], flag.upper(), *_FLAG_TAIL[method])
    assert client.calls == [expected]


@pytest.mark.fixed_client
def test_set_fractional_ex_timedelta_uses_px():
    client = _Recorder()

    client.set("k", "v", ex=timedelta(seconds=10))
    client.set("k", "v", ex=timedelta(milliseconds=500))
    client.set("k", "v", ex=timedelta(microseconds=500))

    assert client.calls[0] == ("SET", "k", "v", "EX", 10)
    assert client.calls[1] == ("SET", "k", "v", "PX", 500)
    assert client.calls[2] == ("SET", "k", "v", "PX", 1)
