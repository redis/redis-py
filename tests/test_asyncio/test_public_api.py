"""
Unit tests for redis.asyncio public API exports.

The sync and asyncio stacks mirror each other, so an exception that the
asyncio stack can raise should be importable from redis.asyncio, not only
from redis.exceptions.
"""

import redis
import redis.asyncio
import redis.exceptions


class TestAsyncioExceptionExports:
    """Tests that redis.asyncio re-exports the same exceptions as redis."""

    def test_exports_every_exception_the_sync_package_exports(self):
        sync_exceptions = {
            name
            for name in redis.__all__
            if isinstance(getattr(redis, name, None), type)
            and issubclass(getattr(redis, name), Exception)
        }
        missing = sorted(sync_exceptions - set(redis.asyncio.__all__))
        assert missing == []

    def test_max_connections_error_is_importable(self):
        # redis.asyncio exports the pools that raise it.
        from redis.asyncio import MaxConnectionsError

        assert MaxConnectionsError is redis.exceptions.MaxConnectionsError

    def test_cluster_exception_is_importable(self):
        from redis.asyncio import RedisClusterException

        assert RedisClusterException is redis.exceptions.RedisClusterException
