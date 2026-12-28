from unittest.mock import AsyncMock, patch

import pytest

import redis.asyncio as aioredis
from redis.commands.metadata import AsyncStaticMetadataResolver
from redis.commands.policies import AsyncStaticPolicyResolver
from redis.exceptions import DataError, RedisClusterException
from redis.cluster import LoadBalancingStrategy
from tests.test_asyncio.test_cluster import (
    default_host,
    default_port,
    get_mocked_redis_client,
)
from tests.test_sort_ro import _StrictBytes

pytestmark = pytest.mark.fixed_client


class TestAsyncSortRoCommand:
    def _client_with_recorder(self):
        client = aioredis.Redis()
        calls: list[tuple[tuple, dict]] = []

        async def fake_execute_command(*args, **options):
            calls.append((args, options))
            return [b"1", b"2"]

        client.execute_command = fake_execute_command
        return client, calls

    async def test_sort_ro_sends_sort_ro_command(self):
        client, calls = self._client_with_recorder()

        res = await client.sort_ro("mylist")

        assert res == [b"1", b"2"]
        assert calls == [(("SORT_RO", "mylist"), {"keys": ["mylist"]})]

    async def test_sort_ro_all_arguments_with_external_keys_omits_cache_keys(self):
        client, calls = self._client_with_recorder()

        await client.sort_ro(
            "mylist",
            start=1,
            num=5,
            by="weight:*",
            get=["#", "obj:*->name"],
            desc=True,
            alpha=True,
        )

        assert calls == [
            (
                (
                    "SORT_RO",
                    "mylist",
                    b"BY",
                    "weight:*",
                    b"LIMIT",
                    1,
                    5,
                    b"GET",
                    "#",
                    b"GET",
                    "obj:*->name",
                    b"DESC",
                    b"ALPHA",
                ),
                {},
            )
        ]

    @pytest.mark.parametrize(
        ("kwargs", "expect_keys"),
        [
            ({"by": None, "get": None}, True),
            ({"by": "nosort", "get": None}, True),
            ({"by": _StrictBytes(b"nosort"), "get": None}, True),
            ({"by": "score:*", "get": None}, False),
            ({"by": _StrictBytes(b"score:*"), "get": None}, False),
            ({"by": None, "get": "#"}, True),
            ({"by": None, "get": _StrictBytes(b"#")}, True),
            ({"by": None, "get": ["#", b"#"]}, True),
            ({"by": None, "get": "obj:*"}, False),
            ({"by": None, "get": ["#", "obj:*"]}, False),
            ({"by": "score:*", "get": "#"}, False),
        ],
    )
    async def test_sort_ro_cache_keys_depend_on_external_key_patterns(
        self, kwargs, expect_keys
    ):
        client, calls = self._client_with_recorder()

        await client.sort_ro("k", **kwargs)

        assert len(calls) == 1
        args, options = calls[0]
        assert args[0] == "SORT_RO"
        assert args[1] == "k"
        if expect_keys:
            assert options == {"keys": ["k"]}
        else:
            assert "keys" not in options

    async def test_sort_ro_consumes_get_generator_once(self):
        client, calls = self._client_with_recorder()

        await client.sort_ro("k", get=(p for p in ["#", "obj:*"]))

        assert calls == [
            (("SORT_RO", "k", b"GET", "#", b"GET", "obj:*"), {}),
        ]

    @pytest.mark.parametrize(
        ("start", "num"),
        [(0, None), (None, 5)],
    )
    async def test_sort_ro_requires_both_start_and_num(self, start, num):
        client, calls = self._client_with_recorder()

        with pytest.raises(DataError, match="must both be specified"):
            await client.sort_ro("k", start=start, num=num)

        assert calls == []

    async def test_sort_still_sends_sort_command(self):
        client, calls = self._client_with_recorder()

        await client.sort("mylist", desc=True, store="dest")

        assert calls == [
            (
                ("SORT", "mylist", b"DESC", b"STORE", "dest"),
                {"groups": None, "keys": ["mylist"]},
            )
        ]

    async def test_pipeline_sort_ro_queues_sort_ro(self):
        client = aioredis.Redis()
        pipe = client.pipeline(transaction=False)

        pipe.sort_ro("a", desc=True)
        pipe.sort_ro("b", by="score:*")

        assert pipe.command_stack == [
            (("SORT_RO", "a", b"DESC"), {"keys": ["a"]}),
            (("SORT_RO", "b", b"BY", "score:*"), {}),
        ]


class TestAsyncSortRoCluster:
    async def test_sort_ro_routes_to_replica_when_replica_reads_enabled(self):
        rc = await get_mocked_redis_client(
            host=default_host,
            port=default_port,
            load_balancing_strategy=LoadBalancingStrategy.ROUND_ROBIN_REPLICAS,
            policy_resolver=AsyncStaticPolicyResolver(),
            metadata_resolver=AsyncStaticMetadataResolver(),
        )
        try:
            assert await rc._is_replica_safe("SORT_RO") is True
            assert await rc._is_replica_safe("SORT") is False

            with (
                patch.object(rc, "_determine_slot", AsyncMock(return_value=0)),
                patch.object(
                    type(rc.nodes_manager),
                    "get_node_from_slot",
                    wraps=rc.nodes_manager.get_node_from_slot,
                ) as get_node,
                patch.object(
                    rc, "_execute_command", AsyncMock(return_value=[b"1", b"2"])
                ),
            ):
                res = await rc.sort_ro("a", desc=True)

            assert res == [b"1", b"2"]
            get_node.assert_called_once()
            assert get_node.call_args.args[1] is True
        finally:
            await rc.aclose()

    async def test_sort_ro_can_be_queued_on_cluster_pipeline(self):
        rc = await get_mocked_redis_client(host=default_host, port=default_port)
        try:
            pipe = rc.pipeline()
            returned = pipe.sort_ro("a", desc=True)
            assert returned is pipe
            queue = pipe._execution_strategy._command_queue
            assert len(queue) == 1
            assert queue[0].args == ("SORT_RO", "a", b"DESC")

            with pytest.raises(RedisClusterException):
                pipe.sort("a", desc=True)
        finally:
            await rc.aclose()
