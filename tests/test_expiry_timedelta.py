"""Sub-second timedeltas must not be truncated to whole seconds.

``expire``, ``setex``, ``hexpire`` and ``sexpire`` used ``int(total_seconds())``.
A 500 ms timedelta became ``0``, and 1.5 seconds became 1. The millisecond
commands already keep the fraction. These tests call the command methods on a
fake client, so they do not need a live Redis server.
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


@pytest.mark.fixed_client
@pytest.mark.parametrize(
    ("method", "whole", "fractional"),
    [
        (
            "expire",
            (("EXPIRE", "k", 10),),
            (("PEXPIRE", "k", 1500),),
        ),
        (
            "setex",
            (("SETEX", "k", 10, "v"),),
            (("PSETEX", "k", 1500, "v"),),
        ),
        (
            "hexpire",
            (("HEXPIRE", "k", 10, "FIELDS", 1, "f"),),
            (("HPEXPIRE", "k", 1500, "FIELDS", 1, "f"),),
        ),
        (
            "sexpire",
            (("SEXPIRE", "k", 10, "MEMBERS", 1, "m"),),
            (("SPEXPIRE", "k", 1500, "MEMBERS", 1, "m"),),
        ),
    ],
)
def test_fractional_timedelta_uses_millisecond_expiry(method, whole, fractional):
    client = _Recorder()
    command = getattr(client, method)
    extra = {"setex": ("v",), "hexpire": ("f",), "sexpire": ("m",)}.get(method, ())

    command("k", timedelta(seconds=10), *extra)
    command("k", timedelta(seconds=1, milliseconds=500), *extra)
    command("k", timedelta(milliseconds=500), *extra)

    assert client.calls[0] == whole[0]
    assert client.calls[1] == fractional[0]
    assert client.calls[2][0] == fractional[0][0]
    assert client.calls[2][2] == 500
