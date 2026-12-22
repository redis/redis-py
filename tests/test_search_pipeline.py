"""Unit tests for search commands queued through ``Redis.pipeline().ft()``.

The replies come from a mocked connection, so no Redis server is needed.
"""

import sys
from unittest.mock import AsyncMock, MagicMock

import pytest

from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.commands.search.aggregation import AggregateRequest, AggregateResult
from redis.commands.search.query import Query
from redis.commands.search.result import Result

RESP2_REPLY = [1, b"doc:1", [b"title", b"hello"]]
RESP3_REPLY = {
    b"attributes": [],
    b"format": b"STRING",
    b"results": [
        {
            b"id": b"doc:1",
            b"extra_attributes": {b"title": b"hello"},
            b"values": [],
        }
    ],
    b"total_results": 1,
    b"warning": [],
}


def _core_pipeline(client):
    return client.pipeline(transaction=False)


def _search_pipeline(client):
    return client.ft().pipeline(transaction=False)


def _mock_client(is_async, replies, **kwargs):
    """Return a client whose connection reads ``replies`` in order."""
    client = (AsyncRedis if is_async else Redis)(**kwargs)
    mock_type = AsyncMock if is_async else MagicMock
    conn = MagicMock(_resp2_fallback=False)
    conn.retry.call_with_retry = lambda do, *args, **kwargs: do()
    conn.send_command = mock_type()
    conn.send_packed_command = mock_type()
    conn.read_response = mock_type(side_effect=replies)
    client.connection_pool.get_connection = mock_type(return_value=conn)
    client.connection_pool.release = mock_type()
    return client


async def _run(
    is_async, reply, queue, make_pipeline=_core_pipeline, callbacks=None, **kwargs
):
    """Queue one command on a pipeline and return its result."""
    client = _mock_client(is_async, [reply], **kwargs)
    for command, callback in (callbacks or {}).items():
        client.set_response_callback(command, callback)
    client_callbacks = dict(client.response_callbacks)

    pipe = make_pipeline(client)
    queued = queue(pipe)
    if is_async:
        await queued
    results = pipe.execute()
    if is_async:
        results = await results

    # The pipeline must not change the callbacks of its client.
    assert client.response_callbacks == client_callbacks
    (result,) = results
    return result


def _search(pipe):
    return pipe.ft().search(Query("hello"))


@pytest.mark.fixed_client
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
class TestSearchOnCorePipeline:
    async def test_default_client_returns_resp2_shape(self, is_async):
        """Regression test for #4804."""
        result = await _run(is_async, RESP3_REPLY, _search)
        assert result == [1, b"doc:1", ["title", b"hello"]]

    @pytest.mark.parametrize("make_pipeline", [_core_pipeline, _search_pipeline])
    @pytest.mark.parametrize(
        "protocol, reply", [(2, RESP2_REPLY), (3, RESP3_REPLY), (None, RESP3_REPLY)]
    )
    async def test_unified_responses_return_result(
        self, is_async, protocol, reply, make_pipeline
    ):
        kwargs = {} if protocol is None else {"protocol": protocol}
        result = await _run(
            is_async, reply, _search, make_pipeline, legacy_responses=False, **kwargs
        )
        assert isinstance(result, Result)
        assert result.total == 1
        assert result.docs[0].id == "doc:1"
        assert result.docs[0].title == "hello"

    async def test_unified_aggregate_returns_result(self, is_async):
        result = await _run(
            is_async,
            [1, [b"title", b"hello"]],
            lambda pipe: pipe.ft().aggregate(AggregateRequest("*")),
            protocol=2,
            legacy_responses=False,
        )
        assert isinstance(result, AggregateResult)
        assert result.rows == [[b"title", b"hello"]]

    @pytest.mark.parametrize("legacy_responses", [True, False])
    @pytest.mark.parametrize(
        "protocol, reply", [(2, RESP2_REPLY), (3, RESP3_REPLY), (None, RESP3_REPLY)]
    )
    async def test_watched_search_is_parsed_once(
        self, is_async, protocol, reply, legacy_responses
    ):
        """Commands between WATCH and MULTI run at once, not in ``execute()``."""
        kwargs = {} if protocol is None else {"protocol": protocol}
        client = _mock_client(
            is_async,
            [b"OK", reply, b"OK"],
            legacy_responses=legacy_responses,
            **kwargs,
        )
        pipe = client.pipeline()
        if is_async:
            async with pipe:
                await pipe.watch("key")
                result = await _search(pipe)
        else:
            with pipe:
                pipe.watch("key")
                result = _search(pipe)

        if protocol == 3 and legacy_responses:
            assert result["total_results"] == 1
            assert result["results"][0]["id"] == "doc:1"
        else:
            assert isinstance(result, Result)
            assert result.total == 1
            assert result.docs[0].title == "hello"

    async def test_core_callbacks_stay_case_insensitive(self, is_async):
        def queue(pipe):
            pipe.ft()
            return pipe.execute_command("set", "key", "value")

        assert await _run(is_async, b"OK", queue) is True

    @pytest.mark.parametrize("make_pipeline", [_core_pipeline, _search_pipeline])
    @pytest.mark.parametrize("protocol", [2, 3])
    @pytest.mark.filterwarnings("ignore:Call to deprecated config_set")
    async def test_config_set_reply_is_not_parsed_as_config_get(
        self, is_async, protocol, make_pipeline
    ):
        def queue(pipe):
            search = pipe if make_pipeline is _search_pipeline else pipe.ft()
            return search.config_set("TIMEOUT", "100")

        result = await _run(
            is_async,
            b"OK",
            queue,
            make_pipeline,
            protocol=protocol,
            legacy_responses=False,
        )
        assert result == b"OK"

    @pytest.mark.parametrize(
        "command", [("FT.SEARCH", "idx", "hello"), ("FT.INFO", "idx")]
    )
    @pytest.mark.parametrize("legacy_responses", [True, False])
    @pytest.mark.parametrize("protocol, reply", [(2, RESP2_REPLY), (3, RESP3_REPLY)])
    async def test_raw_command_stays_raw(
        self, is_async, protocol, reply, legacy_responses, command
    ):
        def queue(pipe):
            pipe.ft()
            return pipe.execute_command(*command)

        result = await _run(
            is_async,
            reply,
            queue,
            protocol=protocol,
            legacy_responses=legacy_responses,
        )
        assert result == reply

    async def test_raw_command_uses_the_callback_of_the_user(self, is_async):
        def queue(pipe):
            pipe.ft()
            pipe.ft()
            return pipe.execute_command("FT.INFO", "idx")

        result = await _run(
            is_async,
            [],
            queue,
            callbacks={"FT.INFO": lambda res: "parsed"},
            legacy_responses=False,
        )
        assert result == "parsed"

    async def test_callback_of_the_user_gets_no_internal_option(self, is_async):
        result = await _run(
            is_async,
            b"",
            lambda pipe: pipe.ft().explain(Query("hello")),
            callbacks={"FT.EXPLAIN": lambda res: "parsed"},
        )
        assert result == "parsed"

    @pytest.mark.parametrize("watch", [False, True])
    async def test_callback_of_the_user_gets_no_parser_option(self, is_async, watch):
        """RESP2 legacy mode has no module callback for ``FT.SEARCH``."""
        replies = [b"OK", RESP2_REPLY, b"OK"] if watch else [RESP2_REPLY]
        client = _mock_client(is_async, replies, protocol=2)
        seen = []

        def callback(res):
            seen.append(res)
            return res

        client.set_response_callback("FT.SEARCH", callback)
        pipe = client.pipeline(transaction=False)
        if is_async:
            async with pipe:
                if watch:
                    await pipe.watch("key")
                await _search(pipe)
                await pipe.execute()
        else:
            with pipe:
                if watch:
                    pipe.watch("key")
                _search(pipe)
                pipe.execute()
        assert seen == [RESP2_REPLY]

    @pytest.mark.parametrize("legacy_responses", [True, False])
    @pytest.mark.parametrize("protocol, reply", [(2, RESP2_REPLY), (3, RESP3_REPLY)])
    async def test_search_callback_set_after_ft_gets_no_parser_option(
        self, is_async, protocol, reply, legacy_responses
    ):
        def queue(pipe):
            queued = _search(pipe)
            pipe.set_response_callback("FT.SEARCH", lambda res: "parsed")
            return queued

        result = await _run(
            is_async,
            reply,
            queue,
            protocol=protocol,
            legacy_responses=legacy_responses,
        )
        assert result == "parsed"

    async def test_callback_set_after_ft_replaces_the_module_callback(self, is_async):
        def queue(pipe):
            queued = pipe.ft().info()
            pipe.set_response_callback("FT.INFO", lambda res: "parsed")
            pipe.ft()
            return queued

        assert await _run(is_async, [], queue, legacy_responses=False) == "parsed"

    @pytest.mark.parametrize("set_after", [False, True], ids=["before", "after"])
    async def test_falsy_callback_is_invoked(self, is_async, set_after):
        class FalsyCallback:
            def __len__(self):
                return 0

            def __call__(self, res):
                return "parsed"

        callback = FalsyCallback()
        if set_after:

            def queue(pipe):
                queued = pipe.ft().info()
                pipe.set_response_callback("FT.INFO", callback)
                return queued

            callbacks = None
        else:

            def queue(pipe):
                pipe.ft()
                return pipe.execute_command("FT.INFO", "idx")

            callbacks = {"FT.INFO": callback}

        result = await _run(
            is_async,
            [],
            queue,
            callbacks=callbacks,
            legacy_responses=False,
        )
        assert result == "parsed"

    async def test_repeated_ft_calls_do_not_nest_callbacks(self, is_async):
        def queue(pipe):
            for _ in range(sys.getrecursionlimit()):
                pipe.ft()
            return pipe.execute_command("FT.SEARCH", "idx", "hello")

        assert await _run(is_async, RESP3_REPLY, queue) == RESP3_REPLY
