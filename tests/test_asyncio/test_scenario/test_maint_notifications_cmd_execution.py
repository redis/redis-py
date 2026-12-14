"""Async standalone and cluster client command execution during maintenance
operations, with maintenance notifications (Smart Client Handoffs) enabled.

The async counterpart of tests/test_scenario/test_maint_notifications_cmd_execution.py,
which describes the scenarios and the checks. The app's workers are tasks and the
monitor samples from a task on the same event loop. The timeline, the thresholds and
the validations are shared with the sync suite.
"""

import logging
from typing import Any

import pytest

from redis.maint_notifications import EndpointType
from tests.test_asyncio.test_scenario.async_maint_notifications_scenario_helpers import (
    AsyncClusterNotificationsScenarioBase,
    AsyncStandaloneNotificationsScenarioBase,
)
from tests.test_scenario.conftest import (
    _FAULT_INJECTOR_CLIENT_OSS_API,
    _FAULT_INJECTOR_STANDALONE_CLIENT,
)
from tests.test_scenario.fault_injector_client import (
    SlotMigrateEffects,
    TopologyChangeStandaloneEffects,
)
from tests.test_scenario.maint_notifications_helpers import generate_params
from tests.test_scenario.maint_operations_helpers import SINGLE_OPERATION_TEST_TIMEOUT


class TestAsyncStandaloneClientCommandsExecutionWithPushNotificationsWithEffectTrigger(
    AsyncStandaloneNotificationsScenarioBase
):
    """The async counterpart of
    TestStandaloneClientCommandsExecutionWithPushNotificationsWithEffectTrigger in the
    sync suite."""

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
    async def test_command_execution_during_maintenance(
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
        await self._start_app(monkeypatch, db_config, endpoint_type=endpoint_type)
        await self._run_effect(effect_name, trigger)


class TestAsyncClusterClientCommandsExecutionWithPushNotificationsWithEffectTrigger(
    AsyncClusterNotificationsScenarioBase
):
    """The async counterpart of
    TestClusterClientCommandsExecutionWithPushNotificationsWithEffectTrigger in the
    sync suite."""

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
    async def test_command_execution_during_slot_shuffle_no_node_replacement(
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
        await self._start_app(monkeypatch, db_config)
        await self._run_effect(effect_name, trigger)
