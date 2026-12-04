"""The scenario base classes of the command execution tests with maintenance
notifications enabled (tests/test_scenario/test_maint_notifications_cmd_execution.py).

They run the scenarios of tests/test_scenario/test_maint_operations_sch_off.py, with
the same app, monitors and validations, on clients that get maintenance
notifications.
What differs:
- The client has maintenance notifications on, a socket timeout of
  NOTIFICATIONS_SOCKET_TIMEOUT, a connect timeout of NOTIFICATIONS_CONNECT_TIMEOUT
  and NOTIFICATIONS_RETRIES retry.
- The app runs every workload but the blocking one. Blocking commands, client-side
  caching and pub/sub behave differently during maintenance. They need tests of
  their own.
- No command may fail, apart from the best-effort timeouts that
  is_best_effort_timeout allows.
- From the fault injector call until MAINTENANCE_TIMEOUT_MARGIN seconds after the
  operation, no attempt or connect may time out either, even when the retry then
  runs the command; see validate_errors_with_notifications.
- At the end, every connection is back in its default state: no maintenance state,
  the configured timeout and the configured host.
- The app keeps running for NOTIFICATIONS_OPERATE_SECONDS after the effect.
"""

from typing import Any, Callable

from redis import Redis, RedisCluster
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.maint_notifications import EndpointType
from tests.test_scenario.conftest import (
    get_cluster_client_maint_notifications,
    get_standalone_client_maint_notifications,
)
from tests.test_scenario.maint_operations_helpers import (
    SCENARIO_WORKLOADS,
    ClusterMaintScenarioBase,
    StandaloneMaintScenarioBase,
    WorkloadRun,
    validate_errors_with_notifications,
)
from tests.test_scenario.scenario_monitor import instrument, instrument_notifications
from tests.test_scenario.scenario_workloads import BlockingWorkload, CommandError

# The socket timeout of the clients.
# It is short, so a command sent before the client relaxed its connection can time
# out before the relaxed timeout applies.
NOTIFICATIONS_SOCKET_TIMEOUT = 1
# The connect timeout of the clients.
# A lost TCP SYN is first sent again after 1 second. This timeout leaves time for
# it, so one lost packet does not fail the connect.
NOTIFICATIONS_CONNECT_TIMEOUT = 3
# How many times the client runs a command again after a connection error or a
# timeout.
# The retry rides out a network hiccup outside the operations. During an operation,
# a timeout fails the scenario even when the retry then runs the command.
NOTIFICATIONS_RETRIES = 1
# How long the app keeps running after an effect.
# The client follows the effect from the notifications, so it needs less time than
# the scenarios without them.
NOTIFICATIONS_OPERATE_SECONDS = 20
NOTIFICATIONS_WORKLOADS = [
    name for name in SCENARIO_WORKLOADS if name != BlockingWorkload.name
]
if not NOTIFICATIONS_WORKLOADS:
    raise ValueError(
        "SCENARIO_WORKLOADS names only the blocking workload, which the scenarios "
        "with maintenance notifications do not run"
    )


def uses_client_certs(db_config: dict[str, Any]) -> bool:
    """Whether the database requires a client certificate (mTLS)."""
    certs = db_config.get("authentication_ssl_client_certs")
    return bool(certs) and certs[0].get("client_cert") is not None


class NotificationsScenarioMixin:
    """What the scenarios with maintenance notifications on change in
    MaintScenarioBase. It goes before the base class."""

    workloads = NOTIFICATIONS_WORKLOADS
    operate_seconds = NOTIFICATIONS_OPERATE_SECONDS

    def _instrument(self, monkeypatch):
        """Install the hooks of instrument() and instrument_notifications()."""
        instrument(monkeypatch)
        instrument_notifications(monkeypatch)

    def _validate_errors(
        self,
        run: WorkloadRun,
        expected_errors: Callable[[CommandError], bool] | None,
    ):
        """Check the app's errors; see validate_errors_with_notifications."""
        validate_errors_with_notifications(
            run.app.stats, run.monitor, self._timeline, expected_errors
        )


class StandaloneNotificationsScenarioBase(
    NotificationsScenarioMixin, StandaloneMaintScenarioBase
):
    """Runs a scenario against standalone clients with maintenance notifications
    on.

    The client connects to the endpoint the database config gives, as the
    application of a deployment with Smart Client Handoffs does.
    """

    def _new_client(self, endpoint_type: EndpointType | None = None) -> Redis:
        client = get_standalone_client_maint_notifications(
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

    def _validate_client_state(self, run: WorkloadRun):
        super()._validate_client_state(run)
        self._validate_default_state(
            run.client,
            expected_matching_conns_count="all",
            configured_timeout=NOTIFICATIONS_SOCKET_TIMEOUT,
        )


class ClusterNotificationsScenarioBase(
    NotificationsScenarioMixin, ClusterMaintScenarioBase
):
    """Runs a scenario against cluster clients with maintenance notifications on."""

    def _new_client(self, dynamic_startup_nodes: bool = True) -> RedisCluster:
        client = get_cluster_client_maint_notifications(
            endpoints_config=self._endpoint_config,
            retries=NOTIFICATIONS_RETRIES,
            socket_timeout=NOTIFICATIONS_SOCKET_TIMEOUT,
            socket_connect_timeout=NOTIFICATIONS_CONNECT_TIMEOUT,
            enable_maintenance_notifications=True,
            auth_ssl_client_certs=uses_client_certs(self._db_config),
            dynamic_startup_nodes=dynamic_startup_nodes,
        )
        assert client._oss_cluster_maint_notifications_handler is not None, (
            "The client has no maintenance notifications handler"
        )
        return client

    def _validate_client_state(self, run: WorkloadRun):
        # A notification no worker read, such as the closing SMIGRATED, waits in
        # the buffer of an idle connection. Reading it first lets the client
        # handle it before the checks.
        self._consume_pending_notifications(run.client)
        super()._validate_client_state(run)
        # Every node is checked, so a failure names all the nodes left out of
        # their default state, not only the first one.
        failures: list[str] = []
        for node in list(run.client.nodes_manager.nodes_cache.values()):
            if node.redis_connection is not None:
                try:
                    self._validate_default_state(
                        node.redis_connection,
                        expected_matching_conns_count="all",
                        configured_timeout=NOTIFICATIONS_SOCKET_TIMEOUT,
                    )
                except AssertionError as e:
                    failures.append(f"Node {node.name}: {e}")
        assert not failures, "\n".join(failures)

    def _consume_pending_notifications(self, client: RedisCluster):
        """Read the notifications left in the buffers of the client's connections."""
        for node in list(client.nodes_manager.nodes_cache.values()):
            if node.redis_connection is None:
                continue
            for conn in self._get_all_connections_in_pool(node.redis_connection):
                if conn._sock:
                    try:
                        while conn.can_read(timeout=0.2):
                            conn.read_response(push_request=True)
                    except RedisConnectionError:
                        # The server closes the connections to a removed node. A
                        # closed connection has nothing left to read.
                        pass
