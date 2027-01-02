from unittest.mock import MagicMock

import pytest

from redis.multidb.client import PubSub


@pytest.mark.fixed_client
def test_multidb_pubsub_context_manager_resets_on_exit():
    client = MagicMock()
    ps = PubSub(client)
    with ps as entered:
        assert entered is ps
    client.command_executor.execute_pubsub_method.assert_called_once_with("reset")


@pytest.mark.fixed_client
def test_multidb_pubsub_context_manager_resets_on_exception():
    client = MagicMock()
    ps = PubSub(client)
    with pytest.raises(RuntimeError, match="boom"):
        with ps:
            raise RuntimeError("boom")
    client.command_executor.execute_pubsub_method.assert_called_once_with("reset")
