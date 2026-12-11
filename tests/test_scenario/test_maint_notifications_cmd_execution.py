"""Standalone and cluster client command execution during maintenance operations,
with maintenance notifications (Smart Client Handoffs) enabled.

Each test runs one fault injector effect under load, as the scenarios of
tests/test_scenario/test_maint_operations_sch_off.py do, and makes the same checks:
the app's errors, its data, the client's new and held connections, how it follows
the effect, and its final state.
tests/test_scenario/maint_notifications_scenario_helpers.py says what differs with
maintenance notifications on.
The main difference is in the errors: no command may fail, apart from a timeout of a
command in flight when the client relaxed the timeout of its connection.
The client retries a command once. During an operation and shortly after it, a
timeout still fails the test, even when the retry then runs the command.
"""

import logging
from typing import Any

import pytest

from redis.maint_notifications import EndpointType
from tests.test_scenario.conftest import (
    _FAULT_INJECTOR_CLIENT_OSS_API,
    _FAULT_INJECTOR_STANDALONE_CLIENT,
)
from tests.test_scenario.fault_injector_client import (
    SlotMigrateEffects,
    TopologyChangeStandaloneEffects,
)
from tests.test_scenario.maint_notifications_helpers import generate_params
from tests.test_scenario.maint_notifications_scenario_helpers import (
    ClusterNotificationsScenarioBase,
    StandaloneNotificationsScenarioBase,
)
from tests.test_scenario.maint_operations_helpers import SINGLE_OPERATION_TEST_TIMEOUT


class TestStandaloneClientCommandsExecutionWithPushNotificationsWithEffectTrigger(
    StandaloneNotificationsScenarioBase
):
    """Every standalone effect under load, with maintenance notifications on."""

    # TODO: re-enable TopologyChangeStandaloneEffects.DNS_RESOLUTION_CHANGE once the
    # effect is troubleshooted and fixed.
    @pytest.mark.timeout(SINGLE_OPERATION_TEST_TIMEOUT)
    @pytest.mark.parametrize(
        "effect_name, trigger, db_config, db_name, endpoint_type",
        generate_params(
            _FAULT_INJECTOR_STANDALONE_CLIENT,
            [
                TopologyChangeStandaloneEffects.DATA_MOVEMENT_NO_CONN_DROP,
                TopologyChangeStandaloneEffects.DATA_MOVEMENT_CONN_DROP,
                TopologyChangeStandaloneEffects.CONN_DROP,
                # TopologyChangeStandaloneEffects.DNS_RESOLUTION_CHANGE,
            ],
            endpoint_types=[
                EndpointType.EXTERNAL_FQDN,
                EndpointType.EXTERNAL_IP,
                EndpointType.NONE,
            ],
        ),
    )
    def test_command_execution_during_maintenance(
        self,
        monkeypatch,
        effect_name: TopologyChangeStandaloneEffects,
        trigger: str,
        db_config: dict[str, Any],
        db_name: str,
        endpoint_type: EndpointType,
    ):
        """The effect under load fails no command, apart from best-effort timeouts.

        The client follows the effect as its expectation says, and ends with every
        connection in its default state.
        """
        logging.info(f"DB name: {db_name}, endpoint type: {endpoint_type}")
        self._start_app(monkeypatch, db_config, endpoint_type=endpoint_type)
        self._run_effect(effect_name, trigger)


class TestClusterClientCommandsExecutionWithPushNotificationsWithEffectTrigger(
    ClusterNotificationsScenarioBase
):
    """Every cluster effect that keeps the nodes it does not add or remove, under
    load, with maintenance notifications on."""

    @pytest.mark.timeout(SINGLE_OPERATION_TEST_TIMEOUT)
    @pytest.mark.parametrize(
        "effect_name, trigger, db_config, db_name",
        generate_params(
            _FAULT_INJECTOR_CLIENT_OSS_API,
            [
                SlotMigrateEffects.SLOT_SHUFFLE,
                SlotMigrateEffects.REMOVE,
                SlotMigrateEffects.ADD,
            ],
        ),
    )
    def test_command_execution_during_slot_shuffle_no_node_replacement(
        self,
        monkeypatch,
        effect_name: SlotMigrateEffects,
        trigger: str,
        db_config: dict[str, Any],
        db_name: str,
    ):
        """The effect under load fails no command, apart from best-effort timeouts.

        The client follows the effect as its expectation says, and ends with every
        connection in its default state.
        """
        logging.info(f"DB name: {db_name}")
        self._start_app(monkeypatch, db_config)
        self._run_effect(effect_name, trigger)
