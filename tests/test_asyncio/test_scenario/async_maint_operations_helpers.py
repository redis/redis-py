"""The async scenario base classes of the maintenance operation tests with
maintenance notifications disabled. The thresholds, the validations and the
expectations are shared with the sync suite, in
tests/test_scenario/maint_operations_helpers.py.
"""

import asyncio
import logging
import uuid
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Literal

import pytest
import pytest_asyncio

from redis.asyncio import Redis, RedisCluster
from tests.test_asyncio.test_scenario.async_fault_injector_client import (
    AsyncFaultInjectorClient,
)
from tests.test_asyncio.test_scenario.async_scenario_monitor import (
    AsyncClientMonitor,
    _client_connections,
    _closed_peers,
    _connected_peers,
    _open_sockets,
    _snapshot,
    instrument,
)
from tests.test_asyncio.test_scenario.async_scenario_workloads import (
    ASYNC_WORKLOAD_CLASSES,
    AsyncScenarioApp,
)
from tests.test_asyncio.test_scenario.conftest import (
    get_async_cluster_client_maint_notifications,
    get_async_standalone_client_maint_notifications,
    initialize_cluster_client,
)
from tests.test_asyncio.test_scenario.test_maint_notifications import (
    TestAsyncPushNotificationsBase,
)
from tests.test_scenario.conftest import CLIENT_TIMEOUT
from tests.test_scenario.fault_injector_client import (
    SlotMigrateEffects,
    TopologyChangeStandaloneEffects,
)
from tests.test_scenario.maint_notifications_helpers import KeyGenerationHelpers
from tests.test_scenario.maint_operations_helpers import (
    CLUSTER_EFFECT_EXPECTATIONS,
    MIN_RECOVERED_THROUGHPUT_RATIO,
    NODE_MAINTENANCE_ACTIVE_TIMEOUT,
    NODE_MAINTENANCE_OP_TIMEOUT,
    OPERATE_SECONDS,
    RECOVERY_TIMEOUT,
    SCENARIO_WORKLOADS,
    STANDALONE_EFFECT_EXPECTATIONS,
    STEADY_SECONDS,
    WARMUP_EXTRA_SECONDS,
    WARMUP_SECONDS,
    WORKERS,
    Expectation,
    log_summary,
    missing_connections,
    slots_moved_expectation,
    throughput_status,
    validate_connections,
    validate_errors,
    validate_expected_errors,
    validate_final_state,
    validate_held_connections,
    validate_notifications_disabled,
    validate_process_sockets,
    validate_slot_coverage,
    validate_slots,
    validate_standalone_notifications_disabled,
    validate_steady_throughput,
)
from tests.test_scenario.scenario_monitor import (
    Timeline,
    _Event,
    _now,
    _primaries,
    _slot_map,
    bound_to,
    process_sockets_to,
    request_rtts,
    unattributed_events,
)
from tests.test_scenario.scenario_workloads import CommandError, keys_on_every_primary


@dataclass
class AsyncWorkloadRun:
    """The async counterpart of WorkloadRun in the sync suite."""

    name: str
    client: Redis | RedisCluster
    monitor: AsyncClientMonitor
    app: AsyncScenarioApp
    baseline: float = 0.0


async def collect_async_failure(
    failures: list[str], workload: str, check: Callable[[], Awaitable[None]]
):
    """The async counterpart of collect_failure in the sync suite."""
    try:
        await check()
    except AssertionError as e:
        failures.append(f"[{workload}] {e}")


class AsyncMaintScenarioBase(TestAsyncPushNotificationsBase):
    """Runs a scenario: the app in the background, operations in the main task.

    The async counterpart of MaintScenarioBase in the sync suite.
    The subclasses AsyncClusterMaintScenarioBase and
    AsyncStandaloneMaintScenarioBase supply the client-specific parts:
    - _new_client creates the client.
    - _worker_keys picks the keys of each worker.
    - _validate_client_state checks the client at the end.
    - _effect_expectation says what the client must see after an effect.

    A suite with maintenance notifications on changes the class attributes, the
    hooks (_instrument) and the error checks (_validate_errors).
    """

    # The workloads the app runs, and how long it keeps running after an effect.
    workloads: list[str] = SCENARIO_WORKLOADS
    operate_seconds: float = OPERATE_SECONDS

    @pytest_asyncio.fixture(autouse=True)
    async def setup_and_cleanup(
        self, fault_injector_client_oss_api: AsyncFaultInjectorClient
    ):
        self._fault_injector = fault_injector_client_oss_api
        self._bdb_name = None
        self._endpoint_config = None
        self._runs: list[AsyncWorkloadRun] = []
        self._timeline = Timeline()
        self._db_config: dict[str, Any] = {}
        self._db_port = 0
        self._nodes_in_maintenance: set[int] = set()

        yield

        logging.info("Starting cleanup...")
        try:
            for run in self._runs:
                await run.app.stop()
            for run in self._runs:
                await run.monitor.stop()
            for run in self._runs:
                await run.client.aclose()
            self._runs = []
        finally:
            # The cluster is shared with the later tests, so it is restored even
            # when stopping the app or closing a client fails.
            if self._bdb_name:
                await self.delete_prev_db(self._fault_injector, self._bdb_name)
            for node_id in list(self._nodes_in_maintenance):
                # A scenario that ends with a node in maintenance, or fails before
                # its failback, leaves the node evacuated. The database is gone by
                # now, so take the node out of maintenance without moving shards
                # back; later tests get the whole cluster.
                try:
                    await self._node_maintenance("exit", node_id, restore_shards=False)
                except (Exception, pytest.fail.Exception) as e:
                    logging.error(
                        f"Failed to take node {node_id} out of maintenance: {e}"
                    )
            logging.info("Cleanup finished")

    async def _start_app(
        self,
        monkeypatch,
        db_config: dict[str, Any],
        **client_kwargs,
    ) -> list[AsyncWorkloadRun]:
        """Create a new database and a client per workload, start the apps and the
        monitors, and warm up.

        Returns the workload runs. Each client serves its workload for the whole
        scenario.
        client_kwargs are passed to _new_client.
        """
        # A database of its own: a unique name and a port RE picks, so nothing an
        # earlier test left behind affects this one.
        db_config = {
            **db_config,
            "name": f"{db_config['name']}-{uuid.uuid4().hex[:6]}",
        }
        db_config.pop("port", None)
        self._bdb_name = db_config["name"]
        self._db_config = db_config
        self._endpoint_config = await self.create_db(self._fault_injector, db_config)
        # Every new connection, also to a node that returns from maintenance, must
        # pass AUTH, as in the drill. The fault injector gives every database it
        # creates a password.
        assert self._endpoint_config.get("password"), (
            "The database has no password, so the client never sends AUTH"
        )
        self._db_port = self._endpoint_config["raw_endpoints"][0]["port"]

        # The hooks go in first, so each monitor also sees its client's first
        # connects and refresh.
        self._instrument(monkeypatch)
        for name in self.workloads:
            self._runs.append(await self._new_run(name, **client_kwargs))

        self._timeline = Timeline()
        for run in self._runs:
            run.monitor.start()
            run.app.start()
        await asyncio.sleep(WARMUP_SECONDS)
        await self._wait_for_warm_pools()
        self._timeline.warmed_up = _now()
        for run in self._runs:
            run.baseline = run.app.stats.recent_throughput()
            logging.info(
                f"[{run.name}] Warmed up: primaries "
                f"{sorted(_primaries(run.client))}, {run.baseline:.0f} ops/s"
            )
        self._validate_process_sockets("after the warm-up")
        return self._runs

    async def _wait_for_warm_pools(self):
        """Wait, at most WARMUP_EXTRA_SECONDS, until every worker has its
        connection to every primary, so the warm-up baseline is what the app needs.
        """
        deadline = _now() + WARMUP_EXTRA_SECONDS
        started = _now()
        while True:
            missing = {}
            for run in self._runs:
                snapshot = _snapshot(run.client)
                missing[run.name] = missing_connections(snapshot, snapshot.primaries)
            if not any(missing.values()) or _now() >= deadline:
                break
            await asyncio.sleep(1)
        if _now() > started + 1 or any(missing.values()):
            logging.info(
                f"Warm-up extended by {_now() - started:.0f}s; connections the "
                f"workers still lack: {missing}"
            )

    def _instrument(self, monkeypatch):
        """Install the hooks that feed the monitors; see instrument()."""
        instrument(monkeypatch)

    def _validate_errors(
        self,
        run: AsyncWorkloadRun,
        expected_errors: Callable[[CommandError], bool] | None,
    ):
        """Check the app's errors; see validate_errors."""
        validate_errors(run.app.stats, self._timeline, expected_errors)

    async def _new_client(self, **client_kwargs) -> Redis | RedisCluster:
        """A client of the database with maintenance notifications disabled."""
        raise NotImplementedError

    def _worker_keys(
        self, client: Redis | RedisCluster, prefix: str, index: int
    ) -> list[str]:
        """The keys of worker number index (of WORKERS), named with prefix."""
        raise NotImplementedError

    async def _validate_client_state(self, run: AsyncWorkloadRun):
        """Check the client's state at the end, after its monitor has stopped."""
        raise NotImplementedError

    def _effect_expectation(
        self,
        effect: SlotMigrateEffects | TopologyChangeStandaloneEffects,
        before: set[str],
    ) -> Expectation:
        """What the client must see after effect.

        before is the result of _common_primaries() from before the operation.
        """
        raise NotImplementedError

    async def _new_run(self, workload: str, **client_kwargs) -> AsyncWorkloadRun:
        monitor = AsyncClientMonitor(
            lambda: _snapshot(client),
            workload,
            lambda: request_rtts(_client_connections(client)),
        )
        with bound_to(monitor):
            client = await self._new_client(**client_kwargs)
        app = AsyncScenarioApp(
            client,
            ASYNC_WORKLOAD_CLASSES[workload](),
            [
                self._worker_keys(client, f"maint_{workload}_{index}", index)
                for index in range(WORKERS)
            ],
            monitor,
        )
        return AsyncWorkloadRun(workload, client, monitor, app)

    def _common_primaries(self) -> set[str]:
        """The primaries every client sees; they must all see the same."""
        primaries = {run.name: _primaries(run.client) for run in self._runs}
        common = next(iter(primaries.values()))
        assert all(p == common for p in primaries.values()), (
            f"The clients see different primaries: {primaries}"
        )
        return common

    def _validate_process_sockets(self, when: str):
        validate_process_sockets(
            sum(_open_sockets(run.client) for run in self._runs),
            self._db_port,
            when,
            clients=len(self._runs),
        )

    def _log_summaries(self):
        """Log what every client did so far, for a scenario that fails before
        _finish logs it."""
        for run in self._runs:
            log_summary(run.name, run.monitor, run.app.stats, self._timeline)

    async def _wait_for_recovery(
        self,
        condition: Callable[[Redis | RedisCluster], bool],
        status: Callable[[AsyncWorkloadRun], str],
    ) -> float:
        """Wait until condition(client) holds and the throughput is back, for every
        workload.

        Returns the time it happened. status(run) describes a workload's state for
        the failure message.
        """
        deadline = _now() + RECOVERY_TIMEOUT
        while True:
            pending = [
                run
                for run in self._runs
                if not (
                    condition(run.client)
                    and run.app.stats.recent_throughput()
                    >= MIN_RECOVERED_THROUGHPUT_RATIO * run.baseline
                )
            ]
            if not pending:
                return _now()
            if _now() >= deadline:
                break
            await asyncio.sleep(1)
        self._log_summaries()
        pytest.fail(
            f"No recovery within {RECOVERY_TIMEOUT}s after "
            f"{self._timeline.operations[-1].name}: "
            + "; ".join(f"[{run.name}] {status(run)}" for run in pending)
        )

    async def _finish(
        self,
        expected_errors: Callable[[CommandError], bool] | None = None,
        validate_run: Callable[[AsyncWorkloadRun], None] | None = None,
        expected_dials: Callable[[_Event], bool] | None = None,
    ):
        """Run the steady window, stop the apps, validate and close the clients.

        expected_errors marks the app errors the scenario causes on purpose; see
        validate_errors. expected_dials marks its new connections; see
        validate_connections. validate_run(run) adds the scenario's own checks of
        each workload. Every workload is validated, and all the failures are reported
        together.
        """
        timeline, runs = self._timeline, self._runs
        timeline.steady_started = _now()
        await asyncio.sleep(STEADY_SECONDS)
        timeline.steady_done = _now()
        for run in runs:
            await run.app.stop()
        for run in runs:
            await run.monitor.stop()

        failures: list[str] = []
        for run in runs:
            log_summary(run.name, run.monitor, run.app.stats, timeline)

            async def check(run=run):
                with bound_to(run.monitor):
                    self._validate_errors(run, expected_errors)
                    await run.app.validate()
                    validate_connections(run.monitor, timeline, expected_dials)
                    validate_held_connections(run.monitor, timeline)
                    validate_steady_throughput(run.app.stats, run.baseline, timeline)
                    await self._validate_client_state(run)
                if validate_run is not None:
                    validate_run(run)

            await collect_async_failure(failures, run.name, check)

        async def check_process_sockets():
            self._validate_process_sockets("at the end")

        await collect_async_failure(failures, "all", check_process_sockets)

        for run in runs:
            with bound_to(run.monitor):
                await run.client.aclose()
            open_after_close = _open_sockets(run.client)
            if open_after_close:
                failures.append(
                    f"[{run.name}] {open_after_close} socket(s) still open after "
                    f"aclose()"
                )
        self._runs = []
        # The transports close their sockets on the next loop iterations.
        process_after_close = process_sockets_to(self._db_port)
        deadline = _now() + 1
        while process_after_close and _now() < deadline:
            await asyncio.sleep(0.05)
            process_after_close = process_sockets_to(self._db_port)
        if process_after_close:
            failures.append(
                f"[all] The process still has {process_after_close} sockets to port "
                f"{self._db_port} after aclose()"
            )
        if unattributed_events:
            failures.append(
                f"[all] Hook events no client was bound for, so no monitor counted "
                f"them: {dict(unattributed_events)}"
            )
        if failures:
            pytest.fail("\n".join(failures))

    async def _track_failed_enter(self, action_id: str, key: str = "node_id"):
        """Hand the node of a failed 'enter' to the cleanup.

        An 'enter' that fails may have put its node in maintenance already. The
        fault injector names that node in the output of the failed action.
        key is the name of the output field that holds the node.
        """
        try:
            status = await self._fault_injector.get_action_status(action_id)
        except Exception as e:
            logging.error(f"Failed to read the node of the failed maintenance: {e}")
            return
        node_id = (status.get("output") or {}).get(key)
        if node_id is not None:
            self._nodes_in_maintenance.add(node_id)

    async def _node_maintenance(
        self,
        mode: Literal["enter", "exit"],
        node_id: int | None = None,
        restore_shards: bool = True,
    ) -> dict:
        action_id = await self._fault_injector.node_maintenance(
            self._endpoint_config,
            mode,
            node_id=node_id,
            active_timeout=NODE_MAINTENANCE_ACTIVE_TIMEOUT,
            restore_shards=restore_shards,
        )
        try:
            result = await self._fault_injector.get_operation_result(
                action_id, timeout=NODE_MAINTENANCE_OP_TIMEOUT
            )
        except pytest.fail.Exception:
            if mode == "enter":
                await self._track_failed_enter(action_id)
            raise
        logging.info(f"node_maintenance {mode} result: {result}")
        output = result.get("output", {})
        if mode == "enter":
            self._nodes_in_maintenance.add(output["node_id"])
        else:
            self._nodes_in_maintenance.discard(node_id)
        return output

    async def _run_trigger(
        self,
        effect: SlotMigrateEffects | TopologyChangeStandaloneEffects,
        trigger: str,
    ) -> dict:
        """Cause effect with trigger through the fault injector, and wait until the
        action is done.

        If the trigger leaves a node in maintenance, the node is handed to the
        cleanup. The cleanup takes it out of maintenance after the database is
        deleted.
        """
        action_id = await self._fault_injector.trigger_effect(
            self._endpoint_config, effect, trigger
        )
        try:
            result = await self._fault_injector.get_operation_result(
                action_id, timeout=NODE_MAINTENANCE_OP_TIMEOUT
            )
        except pytest.fail.Exception:
            if trigger == "maintenance_mode":
                await self._track_failed_enter(action_id, key="source_node")
            raise
        logging.info(f"{effect.value} {trigger} result: {result}")
        output = result.get("output", {})
        if output.get("maintenance_mode") == "on":
            self._nodes_in_maintenance.add(output["source_node"])
        return output

    async def _run_operation(
        self, name: str, operate: Callable[[set[str]], Awaitable[Expectation]]
    ):
        """Run one operation, keep the app running for operate_seconds, and finish
        the scenario.

        Call _start_app first, so the app is running.
        operate(before) runs the operation and returns the Expectation the client
        must meet. before is the result of _common_primaries() from before the
        operation.
        """
        timeline = self._timeline
        before = self._common_primaries()

        with timeline.operation(name) as op:
            expectation = await operate(before)
        op.settled = await self._wait_for_recovery(
            expectation.reached,
            lambda run: (
                f"{expectation.status(run.client)}, "
                + throughput_status(run.app.stats, run.baseline)
            ),
        )
        for run in self._runs:
            logging.info(f"[{run.name}] After {name}: {expectation.status(run.client)}")
        logging.info(f"Operating for {self.operate_seconds}s")
        await asyncio.sleep(self.operate_seconds)

        def validate_run(run: AsyncWorkloadRun):
            expectation.validate(run.monitor, timeline)
            if expectation.expected_errors is not None:
                validate_expected_errors(
                    run.app.stats,
                    timeline,
                    expectation.expected_errors,
                    expectation.max_expected_errors,
                )

        await self._finish(
            expectation.expected_errors,
            validate_run,
            expectation.expected_dials,
        )

    async def _run_effect(
        self,
        effect: SlotMigrateEffects | TopologyChangeStandaloneEffects,
        trigger: str,
    ):
        """Run one fault injector effect, caused by trigger, as the scenario's
        only operation. See _run_operation."""

        async def operate(before: set[str]) -> Expectation:
            # Built before the trigger runs, so it records what the client saw
            # before the effect.
            expectation = self._effect_expectation(effect, before)
            self._timeline.operations[-1].output = await self._run_trigger(
                effect, trigger
            )
            return expectation

        await self._run_operation(f"{effect.value} by {trigger}", operate)


class AsyncClusterMaintScenarioBase(AsyncMaintScenarioBase):
    """Runs a scenario against async cluster clients (the OSS Cluster API).

    The async counterpart of ClusterMaintScenarioBase in the sync suite.
    """

    async def _new_client(self, dynamic_startup_nodes: bool = True) -> RedisCluster:
        client = get_async_cluster_client_maint_notifications(
            endpoints_config=self._endpoint_config,
            enable_maintenance_notifications=False,
            dynamic_startup_nodes=dynamic_startup_nodes,
        )
        # The async cluster discovers its topology lazily.
        await initialize_cluster_client(client)
        validate_notifications_disabled(client)
        return client

    def _worker_keys(self, client: RedisCluster, prefix: str, index: int) -> list[str]:
        return keys_on_every_primary(
            client, prefix=prefix, index=index, workers=WORKERS
        )

    async def _validate_client_state(self, run: AsyncWorkloadRun):
        validate_slot_coverage(run.monitor, self._timeline)
        validate_final_state(run.monitor)
        validate_slots(run.client)
        assert await run.client.ping(target_nodes=RedisCluster.PRIMARIES), (
            "A primary did not answer PING at the end"
        )

    def _common_slot_map(self) -> dict[int, str]:
        """The slot map every client holds; they must all hold the same."""
        maps = {run.name: _slot_map(run.client) for run in self._runs}
        common = next(iter(maps.values()))
        assert all(m == common for m in maps.values()), (
            f"The clients hold different slot maps: {sorted(maps)}"
        )
        return common

    def _effect_expectation(
        self, effect: SlotMigrateEffects, before: set[str]
    ) -> Expectation:
        if effect == SlotMigrateEffects.SLOT_SHUFFLE:
            return slots_moved_expectation(before, self._common_slot_map())
        return CLUSTER_EFFECT_EXPECTATIONS[effect](before)


class AsyncStandaloneMaintScenarioBase(AsyncMaintScenarioBase):
    """Runs a scenario against async standalone clients.

    The async counterpart of StandaloneMaintScenarioBase in the sync suite.
    A standalone database has one proxy endpoint and no OSS Cluster API.
    The client connects by the endpoint's DNS name. With maintenance notifications
    disabled, DNS is the only way the client learns that the endpoint moved to
    another node.
    """

    async def _new_client(self) -> Redis:
        dns_name = self._endpoint_config["raw_endpoints"][0].get("dns_name")
        assert dns_name, (
            f"The database endpoint has no DNS name: {self._endpoint_config}"
        )
        client = get_async_standalone_client_maint_notifications(
            endpoints_config=self._endpoint_config,
            enable_maintenance_notifications=False,
            socket_connect_timeout=CLIENT_TIMEOUT,
            host_config=dns_name,
        )
        validate_standalone_notifications_disabled(client)
        return client

    def _worker_keys(self, client: Redis, prefix: str, index: int) -> list[str]:
        # One key in each shard's slot range, so every shard behind the endpoint
        # gets load.
        return KeyGenerationHelpers.generate_keys_for_all_shards(
            self._db_config.get("shards_count", 1), prefix
        )

    async def _validate_client_state(self, run: AsyncWorkloadRun):
        validate_final_state(run.monitor)
        assert await run.client.ping(), "The endpoint did not answer PING at the end"

    def _common_peers(self) -> frozenset[str]:
        """The IPs every client is connected to; they must all be the same."""
        peers = {run.name: _connected_peers(run.client) for run in self._runs}
        common = next(iter(peers.values()))
        assert all(p == common for p in peers.values()), (
            f"The clients are connected to different nodes: {peers}"
        )
        return common

    def _effect_expectation(
        self, effect: TopologyChangeStandaloneEffects, before: set[str]
    ) -> Expectation:
        return STANDALONE_EFFECT_EXPECTATIONS[effect](
            self._common_peers(),
            self._timeline,
            self._db_config.get("shards_count", 1),
            connected_peers=_connected_peers,
            closed_peers=_closed_peers,
        )
