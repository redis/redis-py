"""The async scenario base classes of the command execution tests with maintenance
notifications enabled. The async counterpart of
tests/test_scenario/maint_notifications_scenario_helpers.py, which says what differs
from the scenarios without maintenance notifications.
"""

import asyncio
import logging
from typing import Callable

from redis.asyncio import Redis, RedisCluster
from redis.asyncio.cluster import ClusterNode
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.maint_notifications import EndpointType, MaintenanceState
from tests.test_asyncio.test_scenario.async_maint_operations_helpers import (
    AsyncClusterMaintScenarioBase,
    AsyncStandaloneMaintScenarioBase,
    AsyncWorkloadRun,
)
from tests.test_asyncio.test_scenario.async_scenario_monitor import (
    instrument,
    instrument_notifications,
)
from tests.test_asyncio.test_scenario.conftest import (
    get_async_cluster_client_maint_notifications,
    get_async_standalone_client_maint_notifications,
    initialize_cluster_client,
)
from tests.test_scenario.maint_notifications_scenario_helpers import (
    NOTIFICATIONS_CONNECT_TIMEOUT,
    NOTIFICATIONS_OPERATE_SECONDS,
    NOTIFICATIONS_RETRIES,
    NOTIFICATIONS_SOCKET_TIMEOUT,
    NOTIFICATIONS_WORKLOADS,
    uses_client_certs,
)
from tests.test_scenario.maint_operations_helpers import (
    validate_errors_with_notifications,
)
from tests.test_scenario.scenario_workloads import CommandError


class AsyncNotificationsScenarioMixin:
    """The async counterpart of NotificationsScenarioMixin in the sync suite."""

    workloads = NOTIFICATIONS_WORKLOADS
    operate_seconds = NOTIFICATIONS_OPERATE_SECONDS

    def _instrument(self, monkeypatch):
        """Install the hooks of instrument() and instrument_notifications()."""
        instrument(monkeypatch)
        instrument_notifications(monkeypatch)

    def _validate_errors(
        self,
        run: AsyncWorkloadRun,
        expected_errors: Callable[[CommandError], bool] | None,
    ):
        """Check the app's errors; see validate_errors_with_notifications."""
        validate_errors_with_notifications(
            run.app.stats, run.monitor, self._timeline, expected_errors
        )


class AsyncStandaloneNotificationsScenarioBase(
    AsyncNotificationsScenarioMixin, AsyncStandaloneMaintScenarioBase
):
    """The async counterpart of StandaloneNotificationsScenarioBase in the sync
    suite."""

    async def _new_client(self, endpoint_type: EndpointType | None = None) -> Redis:
        client = get_async_standalone_client_maint_notifications(
            endpoints_config=self._endpoint_config,
            retries=NOTIFICATIONS_RETRIES,
            socket_timeout=NOTIFICATIONS_SOCKET_TIMEOUT,
            socket_connect_timeout=NOTIFICATIONS_CONNECT_TIMEOUT,
            enable_maintenance_notifications=True,
            endpoint_type=endpoint_type,
            auth_ssl_client_certs=uses_client_certs(self._db_config),
        )
        assert client.connection_pool.maint_notifications_enabled(), (
            "The client has maintenance notifications disabled"
        )
        return client

    async def _validate_client_state(self, run: AsyncWorkloadRun):
        await super()._validate_client_state(run)
        await self._validate_default_state(
            run.client,
            expected_matching_conns_count="all",
            configured_timeout=NOTIFICATIONS_SOCKET_TIMEOUT,
        )


class AsyncClusterNotificationsScenarioBase(
    AsyncNotificationsScenarioMixin, AsyncClusterMaintScenarioBase
):
    """The async counterpart of ClusterNotificationsScenarioBase in the sync
    suite."""

    async def _new_client(self, dynamic_startup_nodes: bool = True) -> RedisCluster:
        client = get_async_cluster_client_maint_notifications(
            endpoints_config=self._endpoint_config,
            retries=NOTIFICATIONS_RETRIES,
            socket_timeout=NOTIFICATIONS_SOCKET_TIMEOUT,
            socket_connect_timeout=NOTIFICATIONS_CONNECT_TIMEOUT,
            enable_maintenance_notifications=True,
            auth_ssl_client_certs=uses_client_certs(self._db_config),
            dynamic_startup_nodes=dynamic_startup_nodes,
        )
        # The async cluster discovers its topology lazily.
        await initialize_cluster_client(client)
        assert client._oss_cluster_maint_notifications_handler is not None, (
            "The client has no maintenance notifications handler"
        )
        # One connection to each primary, one at a time, before the workers start.
        # The workers all start on one event loop. Their first connects to every
        # node at once would compete for the short connect timeout.
        for node in client.get_primaries():
            await client.execute_command("PING", target_nodes=node)
        return client

    async def _validate_client_state(self, run: AsyncWorkloadRun):
        # The async client handles an SMIGRATED in a background task, and a
        # notification no worker read waits in the buffer of an idle connection.
        # Both are done first, so the client has handled them before the checks.
        await self._wait_for_notification_tasks(run.client)
        await self._consume_pending_notifications(run.client)
        await self._wait_for_notification_tasks(run.client)
        await super()._validate_client_state(run)
        # Every node is checked, so a failure names all the nodes left out of
        # their default state, not only the first one.
        failures: list[str] = []
        for node in list(run.client.nodes_manager.nodes_cache.values()):
            try:
                self._validate_node_default_state(node)
            except AssertionError as e:
                failures.append(str(e))
        assert not failures, "\n".join(failures)

    async def _wait_for_notification_tasks(self, client: RedisCluster):
        """Wait for the client's background tasks that handle notifications."""
        handler = client._oss_cluster_maint_notifications_handler
        for _ in range(100):
            tasks = [t for t in handler._background_tasks if not t.done()]
            if not tasks:
                break
            await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.sleep(0)

    async def _consume_pending_notifications(self, client: RedisCluster):
        """Read the notifications left in the buffers of the client's connections."""
        for node in list(client.nodes_manager.nodes_cache.values()):
            for conn in list(node._connections):
                if not conn.is_connected:
                    continue
                # can_read() only checks the buffer, so give the data in flight a
                # moment to land.
                await asyncio.sleep(0.2)
                try:
                    while await conn.can_read():
                        await conn.read_response(push_request=True)
                except RedisConnectionError:
                    # The server closes the connections to a removed node. A
                    # closed connection has nothing left to read.
                    pass

    def _validate_node_default_state(self, node: ClusterNode):
        """Every connection of node is in its default state.

        The node counterpart of _validate_default_state: no maintenance state, the
        configured timeout and the configured host.
        """
        mismatched = [
            f"{conn}: maintenance_state={conn.maintenance_state}, "
            f"socket_timeout={conn.socket_timeout}, host={conn.host}, "
            f"orig_host_address={getattr(conn, 'orig_host_address', None)}"
            for conn in node._connections
            if not (
                conn.maintenance_state == MaintenanceState.NONE
                and conn.socket_timeout == NOTIFICATIONS_SOCKET_TIMEOUT
                and conn.host == getattr(conn, "orig_host_address", conn.host)
            )
        ]
        logging.info(
            f"Validated {len(node._connections)} connections of node {node.name}"
        )
        assert not mismatched, (
            f"{len(mismatched)} connections of node {node.name} not in their "
            f"default state: {'; '.join(mismatched)}"
        )
