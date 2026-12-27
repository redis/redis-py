"""
The pure-Python async parsers read the values of an aggregate that have already
arrived without awaiting each one. What they return must not depend on how much
of a reply has arrived when it is read.
"""

import asyncio
from types import SimpleNamespace

import pytest
from redis._parsers import Encoder, _AsyncRESP2Parser, _AsyncRESP3Parser
from redis._parsers.socket import LARGE_REPLY_LENGTH
from redis.exceptions import ConnectionError, InvalidResponse, ResponseError

pytestmark = pytest.mark.fixed_client

# Every type a server puts in an aggregate, with nested and empty aggregates
RESP2_REPLY = (
    b"*8\r\n$3\r\nfoo\r\n:-12\r\n+OK\r\n$-1\r\n*-1\r\n$0\r\n\r\n"
    b"*2\r\n*0\r\n*1\r\n$4\r\na\r\nb\r\n-ERR oops\r\n"
)
RESP2_VALUES = [b"foo", -12, b"OK", None, None, b"", [[], [b"a\r\nb"]], "oops"]
RESP3_REPLY = (
    b"*12\r\n$3\r\nfoo\r\n:-12\r\n+OK\r\n_\r\n,1.5\r\n#t\r\n#f\r\n"
    b"(12345678901234567890\r\n=7\r\ntxt:bar\r\n~2\r\n:1\r\n*0\r\n"
    b"%2\r\n$1\r\na\r\n%0\r\n$1\r\nb\r\n*1\r\n:2\r\n!8\r\nERR oops\r\n"
)
RESP3_VALUES = [
    *[b"foo", -12, b"OK", None, 1.5, True, False, 12345678901234567890, b"bar"],
    *[[1, []], {b"a": {}, b"b": [2]}, "oops"],
]


class CountingReader(asyncio.StreamReader):
    """A StreamReader that counts how often the parser reads from it."""

    reads = 0

    async def readline(self):
        self.reads += 1
        return await super().readline()

    async def readexactly(self, n):
        self.reads += 1
        return await super().readexactly(n)


def connect(parser_class, encoder=None):
    parser = parser_class(socket_read_size=65536)
    stream = CountingReader(limit=2**30)
    encoder = encoder or Encoder("utf-8", "strict", False)
    parser.on_connect(SimpleNamespace(_reader=stream, encoder=encoder))
    return parser, stream


def array(*values):
    return b"*%d\r\n" % len(values) + b"".join(values)


def bulk(value):
    return b"$%d\r\n%s\r\n" % (len(value), value)


def comparable(value):
    """Replace errors, which don't compare equal, by their message."""
    if isinstance(value, ResponseError):
        return str(value)
    # a bytearray equals the same bytes, but callers can't hash it
    assert not isinstance(value, bytearray)
    if isinstance(value, list):
        return [comparable(item) for item in value]
    return value


both_parsers = pytest.mark.parametrize(
    "parser_class", [_AsyncRESP2Parser, _AsyncRESP3Parser]
)
all_types = pytest.mark.parametrize(
    "parser_class, reply, expected",
    [
        (_AsyncRESP2Parser, RESP2_REPLY, RESP2_VALUES),
        (_AsyncRESP3Parser, RESP3_REPLY, RESP3_VALUES),
    ],
    ids=["resp2", "resp3"],
)


@both_parsers
@pytest.mark.parametrize("decode_responses", [False, True])
async def test_buffered_values_are_not_read_one_by_one(parser_class, decode_responses):
    parser, stream = connect(parser_class, Encoder("utf-8", "strict", decode_responses))
    pair = array(bulk(b"member"), b":1\r\n")
    stream.feed_data(array(*[pair] * 1000) + b"+next\r\n")

    member = "member" if decode_responses else b"member"
    assert await parser.read_response() == [[member, 1]] * 1000
    # one read per value and one per length would be 4001
    assert stream.reads < 20
    assert await parser.read_response(disable_decoding=True) == b"next"


async def test_buffered_map_is_not_read_one_by_one():
    parser, stream = connect(_AsyncRESP3Parser)
    fields = {b"field%d" % i: b"value%d" % i for i in range(1000)}
    pairs = [bulk(key) + bulk(value) for key, value in fields.items()]
    stream.feed_data(b"%1000\r\n" + b"".join(pairs))

    assert await parser.read_response() == fields
    assert stream.reads < 20


@all_types
@pytest.mark.parametrize("interrupt", [False, True])
async def test_reply_that_arrives_in_two_parts(
    parser_class, reply, expected, interrupt
):
    # an interrupted read is started over by the next one
    for split in range(1, len(reply)):
        parser, stream = connect(parser_class)
        stream.feed_data(reply[:split])
        read = asyncio.create_task(parser.read_response())
        await asyncio.sleep(0)
        assert not read.done()
        if interrupt:
            read.cancel()
            with pytest.raises(asyncio.CancelledError):
                await read
            assert await parser.can_read() is True
            read = asyncio.create_task(parser.read_response())
        stream.feed_data(reply[split:] + b"+next\r\n")

        assert comparable(await read) == expected
        assert await parser.read_response() == b"next"


@both_parsers
@pytest.mark.parametrize("decode_responses", [False, True])
async def test_interrupted_read_of_large_values(parser_class, decode_responses):
    encoder = Encoder("utf-8", "strict", decode_responses)
    a, b, c, d = [bytes([i]) * (LARGE_REPLY_LENGTH + 1) for i in b"abcd"]
    reply = array(b":1\r\n", bulk(a), array(bulk(b), b":2\r\n", bulk(c)), bulk(d))
    if decode_responses:
        a, b, c, d = [value.decode() for value in (a, b, c, d)]
    for split in range(1, len(reply), 500):
        parser, stream = connect(parser_class, encoder)
        stream.feed_data(reply[:split])
        read = asyncio.create_task(parser.read_response())
        await asyncio.sleep(0)
        read.cancel()
        with pytest.raises(asyncio.CancelledError):
            await read
        stream.feed_data(reply[split:] + b"+next\r\n")

        assert await parser.read_response() == [1, a, [b, 2, c], d]
        assert not parser._large_values
        assert await parser.read_response(disable_decoding=True) == b"next"


@both_parsers
async def test_interrupted_reads_do_not_collect_large_values(parser_class):
    parser, stream = connect(parser_class)
    large = b"x" * (LARGE_REPLY_LENGTH + 1)
    stream.feed_data(b"*2\r\n" + bulk(large) + b"*2\r\n" + bulk(large))
    for _ in range(3):
        read = asyncio.create_task(parser.read_response())
        await asyncio.sleep(0)
        read.cancel()
        with pytest.raises(asyncio.CancelledError):
            await read
        # the next read parses every value again
        assert not parser._large_values

    stream.feed_data(b":1\r\n")
    assert await parser.read_response() == [large, [large, 1]]


@both_parsers
async def test_large_values_are_not_kept_twice(parser_class):
    parser, stream = connect(parser_class)
    large = bulk(b"x" * (LARGE_REPLY_LENGTH + 1))
    stream.feed_data(array(large, array(large), large))

    # read_response would drop the bytes it keeps in case the read is interrupted
    a, (b,), c = await parser._read_response()
    kept = {id(chunk) for chunk in parser._chunks}
    assert {id(a), id(b), id(c)} <= kept


@both_parsers
async def test_deeply_nested_values(parser_class):
    parser, stream = connect(parser_class)
    depth = 100
    stream.feed_data(b"*1\r\n" * depth + bulk(b"x") + b"+next\r\n")

    response = await parser.read_response()
    for _ in range(depth):
        (response,) = response
    assert response == b"x"
    assert await parser.read_response() == b"next"


@both_parsers
@pytest.mark.parametrize(
    "bad, error",
    [
        (b":x\r\n", InvalidResponse),
        (b"$x\r\n", InvalidResponse),
        (b"*x\r\n", InvalidResponse),
        (b"\r\n", InvalidResponse),
        (b"+a\nb\r\n", ConnectionError),
        (bulk(b"\xff"), UnicodeDecodeError),
    ],
)
async def test_bad_value_among_buffered_ones(parser_class, bad, error):
    parser, stream = connect(parser_class, Encoder("utf-8", "strict", True))
    stream.feed_data(array(b":1\r\n", bad, b":2\r\n"))

    with pytest.raises(error):
        await parser.read_response()


@pytest.mark.parametrize(
    "value", [b"_\r\n", b",1.5\r\n", b"#t\r\n", b"~0\r\n", b"%0\r\n"]
)
async def test_resp3_type_among_buffered_resp2_values(value):
    parser, stream = connect(_AsyncRESP2Parser)
    stream.feed_data(array(b":1\r\n", value))

    with pytest.raises(InvalidResponse, match="Protocol Error"):
        await parser.read_response()


@both_parsers
async def test_disable_decoding_applies_to_buffered_values(parser_class):
    parser, stream = connect(parser_class, Encoder("utf-8", "strict", True))
    reply = array(bulk(b"a"), b"+b\r\n", array(bulk(b"\xff")))
    stream.feed_data(reply)

    response = await parser.read_response(disable_decoding=True)
    assert response == [b"a", b"b", [b"\xff"]]


@both_parsers
async def test_custom_encoder_decodes_every_value(parser_class):
    class UpperEncoder(Encoder):
        def decode(self, value, force=False):
            return value.upper() if isinstance(value, bytes) else value

    parser, stream = connect(parser_class, UpperEncoder("utf-8", "strict", False))
    stream.feed_data(array(bulk(b"a"), array(bulk(b"b"))))

    assert await parser.read_response() == [b"A", [b"B"]]


async def test_push_request_inside_a_map():
    # push_request returns a push frame in place of a map's value, not of a key
    parser, stream = connect(_AsyncRESP3Parser)
    push = b">2\r\n+other\r\n:7\r\n"
    a, b = bulk(b"a"), bulk(b"b")
    stream.feed_data(b"%2\r\n" + push + a + b":1\r\n" + b + push)

    response = await parser.read_response(push_request=True)
    assert response == {b"a": 1, b"b": [b"other", 7]}
