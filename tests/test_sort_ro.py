import threading
from unittest.mock import MagicMock, patch

import pytest

import redis
from redis.cache import CacheConfig, DefaultCache, TrackingMode
from redis.commands.metadata import StaticMetadataResolver
from redis.commands.policies import StaticPolicyResolver
from redis.connection import CacheProxyConnection, Encoder
from redis.exceptions import DataError, RedisClusterException
from redis.cluster import LoadBalancingStrategy
from tests.test_cluster import default_host, default_port, get_mocked_redis_client

pytestmark = pytest.mark.fixed_client


class _StrictBytes(bytes):
    """Fails if compared directly with a str, mirroring ``python -bb``."""

    __hash__ = bytes.__hash__

    def __eq__(self, other):
        assert not isinstance(other, str), "bytes value compared with a str"
        return super().__eq__(other)


class TestSortRoCommand:
    def _client_with_recorder(self):
        client = redis.Redis()
        calls: list[tuple[tuple, dict]] = []

        def fake_execute_command(*args, **options):
            calls.append((args, options))
            return [b"1", b"2"]

        client.execute_command = fake_execute_command
        return client, calls

    def test_sort_ro_sends_sort_ro_command(self):
        client, calls = self._client_with_recorder()

        res = client.sort_ro("mylist")

        assert res == [b"1", b"2"]
        assert calls == [(("SORT_RO", "mylist"), {"keys": ["mylist"]})]

    def test_sort_ro_all_arguments_with_external_keys_omits_cache_keys(self):
        client, calls = self._client_with_recorder()

        client.sort_ro(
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
            ({"by": b"nosort", "get": None}, True),
            ({"by": _StrictBytes(b"nosort"), "get": None}, True),
            ({"by": bytearray(b"nosort"), "get": None}, False),
            ({"by": memoryview(b"nosort"), "get": None}, True),
            ({"by": memoryview(bytearray(b"nosort")), "get": None}, False),
            ({"by": "\u304a", "get": None}, False),
            ({"by": "", "get": None}, True),
            ({"by": "score:*", "get": None}, False),
            ({"by": b"score:*", "get": None}, False),
            ({"by": _StrictBytes(b"score:*"), "get": None}, False),
            ({"by": bytearray(b"score:*"), "get": None}, False),
            ({"by": memoryview(b"score:*"), "get": None}, False),
            ({"by": None, "get": "#"}, True),
            ({"by": None, "get": b"#"}, True),
            ({"by": None, "get": _StrictBytes(b"#")}, True),
            ({"by": None, "get": ["#", b"#", _StrictBytes(b"#")]}, True),
            ({"by": None, "get": [memoryview(b"#")]}, True),
            ({"by": None, "get": [bytearray(b"#"), memoryview(b"#")]}, False),
            ({"by": None, "get": []}, True),
            ({"by": "nosort", "get": "#"}, True),
            ({"by": None, "get": "obj:*"}, False),
            ({"by": None, "get": b"obj:*"}, False),
            ({"by": None, "get": "literal_key"}, False),
            ({"by": None, "get": ["#", "obj:*"]}, False),
            ({"by": None, "get": [b"#", b"obj:*"]}, False),
            ({"by": "score:*", "get": "#"}, False),
        ],
    )
    def test_sort_ro_cache_keys_depend_on_external_key_patterns(
        self, kwargs, expect_keys
    ):
        client, calls = self._client_with_recorder()

        client.sort_ro("k", **kwargs)

        assert len(calls) == 1
        args, options = calls[0]
        assert args[0] == "SORT_RO"
        assert args[1] == "k"
        if expect_keys:
            assert options == {"keys": ["k"]}
        else:
            assert "keys" not in options

    def test_sort_ro_consumes_get_generator_once(self):
        client, calls = self._client_with_recorder()

        client.sort_ro("k", get=(p for p in ["#", "obj:*"]))

        assert calls == [
            (("SORT_RO", "k", b"GET", "#", b"GET", "obj:*"), {}),
        ]

    def test_sort_ro_consumes_self_only_get_generator_once(self):
        client, calls = self._client_with_recorder()

        client.sort_ro("k", get=(p for p in ["#", b"#"]))

        assert calls == [
            (("SORT_RO", "k", b"GET", "#", b"GET", b"#"), {"keys": ["k"]}),
        ]

    @pytest.mark.parametrize(
        ("start", "num"),
        [(0, None), (None, 5)],
    )
    def test_sort_ro_requires_both_start_and_num(self, start, num):
        client, calls = self._client_with_recorder()

        with pytest.raises(DataError, match="must both be specified"):
            client.sort_ro("k", start=start, num=num)

        assert calls == []

    def test_sort_still_sends_sort_command_with_store_and_groups(self):
        client, calls = self._client_with_recorder()

        client.sort(
            "mylist",
            start=0,
            num=3,
            by="weight:*",
            get=["#", "obj:*"],
            desc=True,
            alpha=True,
            store="dest",
            groups=True,
        )

        assert calls == [
            (
                (
                    "SORT",
                    "mylist",
                    b"BY",
                    "weight:*",
                    b"LIMIT",
                    0,
                    3,
                    b"GET",
                    "#",
                    b"GET",
                    "obj:*",
                    b"DESC",
                    b"ALPHA",
                    b"STORE",
                    "dest",
                ),
                {"groups": 2, "keys": ["mylist"]},
            )
        ]

    def test_pipeline_sort_ro_queues_sort_ro(self):
        client = redis.Redis()
        pipe = client.pipeline(transaction=False)

        pipe.sort_ro("a", desc=True)
        pipe.sort_ro("b", by="score:*")

        assert pipe.command_stack == [
            (("SORT_RO", "a", b"DESC"), {"keys": ["a"]}),
            (("SORT_RO", "b", b"BY", "score:*"), {}),
        ]


class TestSortRoClientSideCache:
    def _make_proxy(self, mode: TrackingMode, replies: list | None = None):
        conn = MagicMock()
        conn.encoder = Encoder("utf-8", "strict", False)
        conn.can_read.return_value = False
        if replies is None:
            conn.read_response.return_value = [b"1", b"2", b"3"]
        else:
            conn.read_response.side_effect = list(replies)
        predicate = (lambda _cmd, _keys: True) if mode is TrackingMode.OPTIN else None
        cache = DefaultCache(
            CacheConfig(max_size=32, tracking_mode=mode, cache_predicate=predicate)
        )
        proxy = CacheProxyConnection(conn, cache, threading.RLock())
        return proxy, conn, cache

    def test_sort_ro_without_external_keys_is_cached_and_invalidated(self):
        proxy, conn, cache = self._make_proxy(TrackingMode.PLAIN)

        # First call misses cache and stores the reply under ("a",)
        proxy.send_command("SORT_RO", "a", b"DESC", keys=["a"])
        first = proxy.read_response()
        assert first == [b"1", b"2", b"3"]
        assert conn.send_command.call_count == 1
        assert cache.size == 1

        # Second identical call is served from cache
        proxy.send_command("SORT_RO", "a", b"DESC", keys=["a"])
        second = proxy.read_response()
        assert second == [b"1", b"2", b"3"]
        assert conn.send_command.call_count == 1

        # Server invalidation on key "a" evicts the cached entry
        cache.delete_by_redis_keys([b"a"])
        assert cache.size == 0

    @pytest.mark.parametrize(
        "mode",
        [TrackingMode.PLAIN, TrackingMode.OPTIN, TrackingMode.OPTOUT],
    )
    def test_sort_ro_with_external_keys_skips_cache(self, mode):
        replies = (
            [b"OK", [b"1", b"2", b"3"]]
            if mode is TrackingMode.OPTOUT
            else [[b"1", b"2", b"3"]]
        )
        proxy, conn, cache = self._make_proxy(mode, replies=replies)
        client = redis.Redis()
        client.execute_command = lambda *args, **kwargs: (
            proxy.send_command(*args, **kwargs),
            proxy.read_response(),
        )[1]

        res = client.sort_ro("a", by="score:*", get="obj:*")

        assert res == [b"1", b"2", b"3"]
        assert cache.size == 0
        if mode is TrackingMode.OPTOUT:
            conn.send_packed_command.assert_called_once()
        else:
            conn.send_command.assert_called_once_with(
                "SORT_RO", "a", b"BY", "score:*", b"GET", "obj:*"
            )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"by": bytearray(b"nosort")},
            {"get": [bytearray(b"#")]},
            {"by": memoryview(bytearray(b"nosort"))},
            {"by": "\u304a"},
        ],
    )
    def test_sort_ro_skips_cache_for_unhashable_or_non_ascii_patterns(self, kwargs):
        proxy, conn, cache = self._make_proxy(
            TrackingMode.PLAIN, replies=[[b"1", b"2"]]
        )
        client = redis.Redis()
        client.execute_command = lambda *args, **kwargs: (
            proxy.send_command(*args, **kwargs),
            proxy.read_response(),
        )[1]

        res = client.sort_ro("a", **kwargs)

        assert res == [b"1", b"2"]
        assert cache.size == 0
        conn.send_command.assert_called_once()

    @pytest.mark.parametrize(
        ("encoding", "decode_responses", "key", "kwargs", "expect_cached"),
        [
            ("utf-8", False, "\u00e9", {}, True),
            ("latin-1", False, "mylist", {}, True),
            ("latin-1", False, "\u00e9", {}, False),
            ("latin-1", False, "\u00c3\u00a9", {}, False),
            ("latin-1", False, b"\xe9", {}, True),
            ("latin-1", True, "\u00e9", {}, True),
            ("latin-1", True, b"\xe9", {}, False),
            ("utf-16", False, "a", {}, False),
            ("utf-16", False, b"a", {"get": "#"}, False),
        ],
    )
    def test_sort_ro_cache_respects_encoder_invalidation_compatibility(
        self, encoding, decode_responses, key, kwargs, expect_cached
    ):
        proxy, conn, cache = self._make_proxy(
            TrackingMode.PLAIN, replies=[[b"1", b"2"]]
        )
        conn.encoder = Encoder(encoding, "strict", decode_responses)
        client = redis.Redis(encoding=encoding, decode_responses=decode_responses)
        client.execute_command = lambda *args, **opts: (
            proxy.send_command(*args, **opts),
            proxy.read_response(),
        )[1]

        res = client.sort_ro(key, **kwargs)

        assert res == [b"1", b"2"]
        if expect_cached:
            assert cache.size == 1
            wire_key = conn.encoder.encode(key)
            inv_key = conn.encoder.decode(wire_key) if decode_responses else wire_key
            cache.delete_by_redis_keys([inv_key])
            assert cache.size == 0
        else:
            assert cache.size == 0


class TestSortRoCluster:
    def test_sort_ro_routes_to_replica_when_replica_reads_enabled(self):
        rc = get_mocked_redis_client(
            host=default_host,
            port=default_port,
            load_balancing_strategy=LoadBalancingStrategy.ROUND_ROBIN_REPLICAS,
            policy_resolver=StaticPolicyResolver(),
            metadata_resolver=StaticMetadataResolver(),
        )
        try:
            assert rc._is_replica_safe("SORT_RO") is True
            assert rc._is_replica_safe("SORT") is False

            with (
                patch.object(rc, "determine_slot", return_value=0),
                patch.object(
                    type(rc.nodes_manager),
                    "get_node_from_slot",
                    wraps=rc.nodes_manager.get_node_from_slot,
                ) as get_node,
                patch.object(rc, "_execute_command", return_value=[b"1", b"2"]),
            ):
                res = rc.sort_ro("a", desc=True)

            assert res == [b"1", b"2"]
            get_node.assert_called_once()
            assert get_node.call_args.args[1] is True
        finally:
            rc.close()

    def test_sort_ro_can_be_queued_on_cluster_pipeline(self):
        rc = get_mocked_redis_client(host=default_host, port=default_port)
        try:
            pipe = rc.pipeline()
            returned = pipe.sort_ro("a", desc=True)
            assert returned is pipe
            queue = pipe._execution_strategy.command_queue
            assert len(queue) == 1
            assert queue[0].args == ("SORT_RO", "a", b"DESC")

            with pytest.raises(RedisClusterException):
                pipe.sort("a", desc=True)
        finally:
            rc.close()
