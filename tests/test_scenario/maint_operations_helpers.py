"""Thresholds, validations and the scenario base classes of the maintenance operation
tests with maintenance notifications disabled
(tests/test_scenario/test_maint_operations_sch_off.py, which describes the scenario
pattern and the checks).

The validations work on the monitor, the timeline and the workload stats, so the
async suite shares them. The async base class is in
tests/test_asyncio/test_scenario/async_maint_operations_helpers.py.
"""

import bisect
import logging
import os
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from functools import partial
from typing import Any, Callable, Literal

import pytest

from redis import Redis, RedisCluster
from redis._parsers.base import DEMOTED_MASTER_UNBLOCKED_ERROR
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio import RedisCluster as AsyncRedisCluster
from redis.crc import REDIS_CLUSTER_HASH_SLOTS
from redis.exceptions import AuthenticationError
from tests.test_scenario.conftest import (
    _FAULT_INJECTOR_CLIENT_OSS_API,
    _FAULT_INJECTOR_STANDALONE_CLIENT,
    CLIENT_TIMEOUT,
    get_cluster_client_maint_notifications,
    get_standalone_client_maint_notifications,
)
from tests.test_scenario.fault_injector_client import (
    FaultInjectorClient,
    SlotMigrateEffects,
    TopologyChangeStandaloneEffects,
)
from tests.test_scenario.maint_notifications_helpers import (
    KeyGenerationHelpers,
    generate_params,
)
from tests.test_scenario.scenario_monitor import (
    AUTH_OUTAGE_SECONDS,
    TRANSITION_MARGIN,
    AuthOutage,
    ClientMonitor,
    ClientSnapshot,
    Operation,
    TimedOutAttempt,
    Timeline,
    _Event,
    _client_connections,
    _mapped_slots,
    _now,
    _open_sockets,
    _primaries,
    _slot_map,
    _slot_owners,
    _snapshot,
    bound_to,
    clock,
    instrument,
    process_sockets_to,
    relaxations,
    request_rtts,
    unattributed_events,
)
from tests.test_scenario.scenario_workloads import (
    WORKLOAD_CLASSES,
    WORKLOADS,
    CommandError,
    ScenarioApp,
    WorkloadStats,
    keys_on_every_primary,
)
from tests.test_scenario.test_maint_notifications import TestPushNotificationsBase

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S:%f",
)


# Load before the first operation, so every node's pool is warm.
WARMUP_SECONDS = 15
# How much longer the warm-up waits for every worker to have its connection to
# every primary. A consumer of the blocking workload spends most of its time
# blocked on one node, so its pools can take longer to fill.
WARMUP_EXTRA_SECONDS = 20
# Load after the last operation has settled, during which nothing may still change.
STEADY_SECONDS = 30
# How long after an operation the client may take to route to the new topology.
RECOVERY_TIMEOUT = 60
# How long the client must open no connection to a returning node for its
# workers' reconnects to count as done; see reconnects_settled.
RECONNECT_QUIET_SECONDS = 10
WORKERS = 10
# The odd workers of the blocking workload, which block on BLPOP.
BLOCKING_CONSUMERS = WORKERS // 2
# Seconds after an operation during which a timeout fails the scenarios with
# maintenance notifications on, even when the client's retry then ran the command;
# see validate_errors_with_notifications.
MAINTENANCE_TIMEOUT_MARGIN = 5
# Starting thresholds, to be tightened from the numbers every run logs.
MAX_TRANSITION_ERROR_RATIO = 0.005
# A node that keeps its shards needs no new connection; this covers a worker that
# happens to need one more connection to it while the load shifts.
STABLE_NODE_DIAL_SLACK = WORKERS
# The Redis Software version under test, which the scenario workflow exports.
RS_VERSION = os.environ.get("RS_VERSION", "")
# Redis Software 8.0.16 closes the connections that block on any shard at the end
# of every failover drain, also on shards that do not move.
CLOSES_BLOCKED_CONNECTIONS_ON_FAILOVER = RS_VERSION == "8.0.16"
# A command the old topology routed can still dial a node after the client dropped
# it, one per worker. Any more means the client keeps sending commands there.
DROPPED_NODE_DIAL_SLACK = WORKERS
# A node that joins starts with no connections, and each worker needs at most one.
JOINING_NODE_MAX_DIALS = 2 * WORKERS + 5
MAX_DIALS_PER_SECOND = 2 * WORKERS + 5
MAX_STEADY_DIALS = 2
# The default topology_refresh_min_interval of the cluster clients.
TOPOLOGY_REFRESH_MIN_INTERVAL = 1.0
REFRESH_SLACK = 2
# How long after a timeout the new connection of its retry and the topology refresh
# it asks for can come. The retry of the app clients backs off up to 1 s, and the
# refresh runs once due, TOPOLOGY_REFRESH_MIN_INTERVAL after the previous one.
TIMEOUT_FOLLOW_UP = 1.0 + TOPOLOGY_REFRESH_MIN_INTERVAL
# The connections the client holds. Each worker needs at most one connection per
# node, so the client holds about WORKERS per node once it is warm; the warm-up
# total is the baseline the whole scenario is held to.
NODE_CONNECTION_SLACK = 2
TOTAL_CONNECTION_SLACK = 5
# How much the held connections may move in the steady window.
STEADY_CONNECTION_DRIFT = 2
# New connections after the warm-up beyond the connections lost in that time.
CHURN_SLACK = 5
MIN_RECOVERED_THROUGHPUT_RATIO = 0.8

# The workloads every scenario runs at the same time, each on a client of its own.
# Set SCENARIO_WORKLOADS to a comma-separated subset of WORKLOADS to run fewer, for
# example SCENARIO_WORKLOADS=blocking to debug one.
SCENARIO_WORKLOADS = [
    name.strip()
    for name in os.environ.get("SCENARIO_WORKLOADS", ",".join(WORKLOADS)).split(",")
    if name.strip()
]
if not SCENARIO_WORKLOADS or set(SCENARIO_WORKLOADS) - set(WORKLOADS):
    raise ValueError(
        f"SCENARIO_WORKLOADS={os.environ.get('SCENARIO_WORKLOADS')!r} must name some "
        f"of {WORKLOADS}"
    )


# The node maintenance and failback scenario.
# Time the node stays in maintenance under load. The drill held it for about ten
# minutes; what matters here is that the client settles on the reduced topology.
HOLD_SECONDS = 30
# Budget for one node_maintenance step: the shard moves plus the fault injector's
# wait for the database to serve again.
NODE_MAINTENANCE_OP_TIMEOUT = 600
NODE_MAINTENANCE_ACTIVE_TIMEOUT = 300
FAILBACK_TEST_TIMEOUT = (
    WARMUP_SECONDS
    + WARMUP_EXTRA_SECONDS
    + 2 * NODE_MAINTENANCE_OP_TIMEOUT
    + HOLD_SECONDS
    + AUTH_OUTAGE_SECONDS
    + RECOVERY_TIMEOUT
    + STEADY_SECONDS
    + 180
)


# The single operation scenario: the operations it runs, named as the fault
# injector's triggers, and how long the app keeps running on the topology the
# operation left.
SINGLE_OPERATIONS = ["maintenance_mode"]
OPERATE_SECONDS = 60
SINGLE_OPERATION_TEST_TIMEOUT = (
    WARMUP_SECONDS
    + WARMUP_EXTRA_SECONDS
    + NODE_MAINTENANCE_OP_TIMEOUT
    + RECOVERY_TIMEOUT
    + OPERATE_SECONDS
    + STEADY_SECONDS
    + 180
)


def _should_skip_db_config(db_config: dict[str, Any]) -> bool:
    """Return True if the scenario tests should not run against db_config.

    For each trigger, the fault injector lists several database configs.
    _node_maintenance_db_configs and _effect_params build their pytest params from
    those lists, and leave out every config for which this returns True.

    A config is skipped if:
    - it enforces mTLS (enforce_client_authentication is enabled),
    - it is a cluster database whose endpoints are not IPs, for example hostname
      endpoints, or
    - it is a cluster database with a single shard.
    The first two do not change the reconnect logic under test, and every run of
    this suite takes several minutes.
    A single shard database lists one node, so the cluster client has no other
    node to learn the new topology from.

    So the tests run against:
    - every standalone database (oss_cluster is False). It has no OSS Cluster API
      endpoint type. Its client connects by the endpoint's DNS name.
    - every cluster database with IP endpoints and more than one shard, as the
      drill's client saw them.
    Both plain TCP and TLS are kept. The drill's application used TLS, which makes
    every reconnect a TLS handshake.
    """
    if db_config.get("enforce_client_authentication") == "enabled":
        return True
    if db_config.get("oss_cluster") is False:
        return False
    if db_config.get("shards_count", 1) == 1:
        return True
    return db_config.get("oss_cluster_api_preferred_endpoint_type") != "ip"


def _tls_id(db_config: dict[str, Any]) -> str:
    return "tls" if db_config.get("tls_mode") == "enabled" else "no_tls"


def _node_maintenance_db_configs() -> list:
    """The database configs of the node maintenance scenarios, as pytest params.

    Configs for which _should_skip_db_config returns True are left out.
    The database is replicated, as production databases are. The maintenance then
    fails the node's masters over to their replicas before it moves the shards
    away.
    """
    return [
        pytest.param({**db_config, "replication": True}, id=_tls_id(db_config))
        for _, _, db_config, _ in generate_params(
            _FAULT_INJECTOR_CLIENT_OSS_API,
            [SlotMigrateEffects.REMOVE],
            include_tls=True,
            triggers=["maintenance_mode"],
        )
        if not _should_skip_db_config(db_config)
    ]


NODE_MAINTENANCE_DB_CONFIGS = _node_maintenance_db_configs()


def _effect_params(
    fault_injector: FaultInjectorClient,
    effects: list[SlotMigrateEffects | TopologyChangeStandaloneEffects],
) -> list:
    """Build the (effect, trigger, db_config) pytest params of the effect scenarios.

    For each effect, every trigger the fault injector offers is included.
    For each trigger, every database config the fault injector lists for it is
    included, unless _should_skip_db_config skips it.
    The config is used as the fault injector gives it, because a trigger may need
    a given shard count, placement or replication.
    The maintenance_mode trigger is included too. That is safe here, because the
    cleanup deletes the database before it takes the node out of maintenance.
    """
    return [
        pytest.param(
            effect,
            trigger,
            db_config,
            id=f"{effect.value}-{trigger}-{_tls_id(db_config)}",
        )
        for effect, trigger, db_config, _ in generate_params(
            fault_injector,
            effects,
            include_tls=True,
            include_maintenance_mode=True,
        )
        if not _should_skip_db_config(db_config)
    ]


# The validations shared by every scenario, for both stacks.


def log_summary(
    workload: str, monitor: ClientMonitor, stats: WorkloadStats, timeline: Timeline
):
    """Log what the client did in each phase of the timeline.

    The commands by worker show whether every worker slowed down, or only some.
    The consumers of the blocking workload wait in BLPOP, so they run fewer.
    The round-trip times are medians by node IP; see ClientMonitor.
    The handshake time is the network alone.
    The request time also includes the server.
    """
    for name, start, end in timeline.phases():
        logging.info(
            f"[{workload}] [{name}] {end - start:.1f}s: "
            f"dials {monitor.by_address('dial', start, end)}, "
            f"marked for reconnect {monitor.by_address('marked', start, end)}, "
            f"dial failures {monitor.count('dial_failure', start=start, end=end)}, "
            f"connect failures {monitor.count('connect_failure', start=start, end=end)}, "
            f"MOVED by node {monitor.by_address('moved', start, end)}, "
            f"refreshes {monitor.count('refresh', start=start, end=end)} "
            f"({monitor.count('refresh_failure', start=start, end=end)} failed), "
            f"topology changes {len(monitor.changes_between(start, end))}, "
            f"commands {stats.commands_between(start, end)}, "
            f"errors {stats.errors_between(start, end)}, "
            f"commands by worker {stats.worker_commands(start, end)}, "
            f"handshake RTT ms {monitor.rtt_by_peer('handshake', start, end)}, "
            f"request RTT ms {monitor.rtt_by_peer('request', start, end)}"
        )
    logging.info(
        f"[{workload}] Topology changes: "
        + "; ".join(
            f"+{sorted(c.added)} -{sorted(c.removed)}" for c in monitor.topology_changes
        )
    )


def _describe_stall(error: CommandError) -> str:
    """The command's attempts that timed out, in wall-clock time (see clock), with
    the TCP state of their sockets."""
    return f"{error.command}: " + ", ".join(
        f"timed out at {clock(attempt.at)}"
        + (
            ""
            if attempt.sent is None
            else f", {attempt.at - attempt.sent:.1f}s after it was sent"
        )
        + f" ({attempt.tcp or 'TCP: unknown'})"
        for attempt in error.timeouts
    )


def lost_on_the_network(error: CommandError) -> bool:
    """Whether the socket of every timed-out attempt of error shows that the
    attempt was lost on the network; see TcpInfo.network_loss.

    Such a timeout is no stall of the server, and no failure of the client.
    """
    return bool(error.timeouts) and all(a.network_loss for a in error.timeouts)


def _log_network_losses(
    errors: list[CommandError], describe: Callable[[CommandError], str]
):
    """Log the timeouts that lost_on_the_network leaves out of a check."""
    if errors:
        logging.warning(
            f"{len(errors)} command(s) timed out because the network lost them, and "
            f"succeeded on the retry: " + "; ".join(describe(e) for e in errors[:5])
        )


def validate_errors(
    stats: WorkloadStats,
    timeline: Timeline,
    expected: Callable[[CommandError], bool] | None = None,
):
    """Check the app's errors, with maintenance notifications off.

    No command may time out, even when the client's retry then ran it.
    With notifications off, a timeout means that the server stalled for longer
    than the client's socket timeout.
    A command the retry ran again is logged and left out when the sockets of its
    timeouts show that the network lost them (see lost_on_the_network).
    expected marks the errors a scenario causes on purpose. They are left out of
    every check here, and the scenario validates them itself.
    """
    recovered = [e for e in stats.recovered if expected is None or not expected(e)]
    _log_network_losses(
        [e for e in recovered if lost_on_the_network(e)], _describe_stall
    )
    stalled = [e for e in recovered if not lost_on_the_network(e)]
    assert not stalled, (
        f"{len(stalled)} command(s) timed out and succeeded only on the retry: the "
        f"server stalled for longer than the client's socket timeout. "
        + "; ".join(_describe_stall(e) for e in stalled[:5])
    )
    errors = [e for e in stats.errors if expected is None or not expected(e)]
    # RedisClusterUnreachableError is not a RedisError, so it lands here too.
    never_allowed = [e for e in errors if not e.is_redis_error or not e.is_transient]
    assert not never_allowed, (
        f"{len(never_allowed)} error(s) that must never happen: "
        + "; ".join(
            f"{e.command} {e.error_type}: {e.message}" for e in never_allowed[:5]
        )
    )

    outside = [e for e in errors if not timeline.in_transition(e.at)]
    assert not outside, f"{len(outside)} error(s) outside the operations: " + "; ".join(
        f"{e.command} {e.error_type}: {e.message}" for e in outside[:5]
    )

    for start, end in timeline.transition_windows():
        in_window = sum(1 for e in errors if start <= e.at <= end)
        commands = stats.commands_between(start, end)
        assert in_window <= MAX_TRANSITION_ERROR_RATIO * max(commands, 1), (
            f"{in_window} errors in {commands} commands during an operation, more "
            f"than {MAX_TRANSITION_ERROR_RATIO:.1%}"
        )


def validate_expected_errors(
    stats: WorkloadStats,
    timeline: Timeline,
    expected: Callable[[CommandError], bool],
    limit: int,
):
    """Check the app errors a scenario causes on purpose, which validate_errors
    leaves out.

    Each must happen during an operation, and there may be at most limit of them.
    """
    errors = [e for e in stats.errors if expected(e)]
    outside = [e for e in errors if not timeline.in_transition(e.at)]
    assert not outside, (
        f"{len(outside)} expected error(s) outside the operations: "
        + "; ".join(f"{e.command} {e.error_type}: {e.message}" for e in outside[:5])
    )
    assert len(errors) <= limit, (
        f"{len(errors)} expected errors, more than {limit}: "
        + "; ".join(f"{e.command} {e.error_type}: {e.message}" for e in errors[:5])
    )


def is_best_effort_timeout(error: CommandError, timeline: Timeline) -> bool:
    """Whether error is a timeout that maintenance notifications allow.

    The client relaxes the timeout of a connection when it processes a
    maintenance notification.
    A command already sent on the connection may still time out: relaxing the
    timeout of a command in flight is best effort.
    So a TimeoutError is allowed if:
    - it happens during an operation, and
    - the client relaxed the connection of every attempt that timed out while the
      attempt was in flight: after it was sent and before it timed out, during the
      same operation.
    A timeout is not allowed on a connection the client did not relax during the
    operation, or for an attempt sent after the connection was relaxed.
    A relax after the attempt timed out does not count either.
    It could not help the attempt, which had already failed.
    The attempt must also time out before the timeout of the first such relax
    runs out.
    Then the deadline that fired is the one set before the relax.
    A timeout that the relaxed timeout let through is a real failure, even if the
    client relaxed the connection again later.
    The hooks of instrument() record the attempts.
    The hooks of instrument_notifications() record the relaxations.
    """
    if error.error_type != "TimeoutError" or not error.timeouts:
        return False
    window = next(
        (
            (start, end)
            for start, end in timeline.transition_windows()
            if start <= error.at <= end
        ),
        None,
    )
    if window is None:
        return False
    start, end = window

    def timed_out_before_relaxed_deadline(attempt: TimedOutAttempt) -> bool:
        if attempt.sent is None:
            return False
        # relaxations are in the order the client made them, so this is the first
        # relax while the attempt was in flight.
        relax = next(
            (
                relax
                for relax in relaxations.get(id(attempt.connection), ())
                if max(start, attempt.sent) <= relax.at <= min(end, attempt.at)
            ),
            None,
        )
        return relax is not None and (
            relax.timeout is None or attempt.at < relax.at + relax.timeout
        )

    return all(timed_out_before_relaxed_deadline(a) for a in error.timeouts)


def _notified_before_timeout(attempt: TimedOutAttempt, timeline: Timeline) -> bool:
    """Whether a maintenance notification relaxed the connection of attempt during
    its operation, before the attempt timed out."""
    start = next(
        (s for s, e in timeline.transition_windows() if s <= attempt.at <= e),
        timeline.started,
    )
    return any(
        start <= relax.at <= attempt.at
        for relax in relaxations.get(id(attempt.connection), ())
    )


def _unnotified(error: CommandError, timeline: Timeline) -> bool:
    """Whether every attempt of error timed out before a maintenance notification
    reached its connection: the server paused traffic without notifying first."""
    return bool(error.timeouts) and not any(
        _notified_before_timeout(attempt, timeline) for attempt in error.timeouts
    )


def _describe_error(error: CommandError, timeline: Timeline) -> str:
    """The error, with its timed-out attempts and when their connections were
    relaxed and to which timeout, in wall-clock time (see clock)."""
    description = f"{error.command} {error.error_type}: {error.message}"
    for attempt in error.timeouts:
        sent = "never" if attempt.sent is None else clock(attempt.sent)
        relaxed = [
            f"{clock(relax.at)} to {relax.timeout}s"
            for relax in relaxations.get(id(attempt.connection), ())
        ]
        description += (
            f" (sent {sent}, timed out {clock(attempt.at)}, "
            f"connection relaxed at {relaxed or 'never'}, "
            f"{attempt.tcp or 'TCP: unknown'}"
        )
        if not _notified_before_timeout(attempt, timeline):
            description += ", no maintenance notification before the timeout"
        description += ")"
    return description


def maintenance_windows(timeline: Timeline) -> list[tuple[float, float]]:
    """(start, end) of each operation: from the fault injector call until
    MAINTENANCE_TIMEOUT_MARGIN seconds after the operation ended."""
    return [
        (op.started, op.end + MAINTENANCE_TIMEOUT_MARGIN) for op in timeline.operations
    ]


def validate_errors_with_notifications(
    stats: WorkloadStats,
    monitor: ClientMonitor,
    timeline: Timeline,
    expected: Callable[[CommandError], bool] | None = None,
):
    """Check the app's errors with maintenance notifications on.

    No command may fail, apart from the timeouts is_best_effort_timeout allows.
    During the maintenance windows (see maintenance_windows), a timeout fails the
    check even when the client's retry then ran the command:
    - no attempt of a command may time out, apart from the timeouts
      is_best_effort_timeout allows.
    - no connect may time out, apart from the connects of a topology refresh,
      after which the client tries another node.
    A command the retry ran again is logged and left out of the first check when
    the sockets of its timeouts show that the network lost them (see
    lost_on_the_network).
    Outside these windows, the retry may hide a timeout.
    expected marks the errors a scenario causes on purpose.
    They are left out here, and the scenario validates them itself.
    """
    windows = maintenance_windows(timeline)

    def in_maintenance(at: float) -> bool:
        return any(start <= at <= end for start, end in windows)

    best_effort: list[CommandError] = []
    rejected: list[CommandError] = []
    for error in stats.errors:
        if expected is not None and expected(error):
            continue
        if is_best_effort_timeout(error, timeline):
            best_effort.append(error)
        else:
            rejected.append(error)
    recovered = [
        error
        for error in stats.recovered
        if (expected is None or not expected(error))
        and any(in_maintenance(attempt.at) for attempt in error.timeouts)
    ]
    recovered_rejected = [
        error for error in recovered if not is_best_effort_timeout(error, timeline)
    ]
    _log_network_losses(
        [e for e in recovered_rejected if lost_on_the_network(e)],
        lambda e: _describe_error(e, timeline),
    )
    recovered_rejected = [e for e in recovered_rejected if not lost_on_the_network(e)]
    connect_timeouts = [
        event
        for event in monitor.events("dial_failure")
        if event.error == "TimeoutError"
        and not event.in_refresh
        and in_maintenance(event.at)
    ]
    logging.info(
        f"{len(best_effort)} timeouts of commands in flight when the client relaxed "
        f"their connection; {len(stats.recovered)} commands the retry ran again "
        f"after a timeout, {len(recovered)} of them during the maintenance windows"
    )
    assert not rejected, (
        f"{len(rejected)} error(s) besides the timeouts of commands in flight when "
        f"the client relaxed their connection: "
        + "; ".join(_describe_error(e, timeline) for e in rejected[:5])
    )
    unnotified = sum(1 for e in recovered_rejected if _unnotified(e, timeline))
    assert not recovered_rejected, (
        f"{len(recovered_rejected)} command(s) timed out during the maintenance "
        f"windows, besides the commands in flight when the client relaxed their "
        f"connection, and succeeded only on the retry. "
        + (
            f"{unnotified} of them timed out before any maintenance notification "
            f"reached their connection: the server paused traffic without "
            f"notifying the client first. "
            if unnotified
            else ""
        )
        + "; ".join(_describe_error(e, timeline) for e in recovered_rejected[:5])
    )
    assert not connect_timeouts, (
        f"{len(connect_timeouts)} connect(s) timed out during the maintenance "
        f"windows: "
        + "; ".join(
            f"{event.address} at {clock(event.at)}" for event in connect_timeouts[:5]
        )
    )


def phases_at(timeline: Timeline, at: float) -> list[str]:
    """The phases of the timeline the one second that starts at at overlaps."""
    return [
        name for name, start, end in timeline.phases() if start < at + 1 and at <= end
    ]


def second_activity(monitor: ClientMonitor, at: float) -> str:
    """What the client did in the one second that starts at at, per node."""
    end = at + 1
    return (
        f"new connections {monitor.by_address('dial', at, end)}, dropped "
        f"{monitor.by_address('drop', at, end)}, failed connects "
        f"{monitor.by_address('connect_failure', at, end)}, failed dials "
        f"{monitor.by_address('dial_failure', at, end)}, refreshes "
        f"{monitor.count('refresh', start=at, end=end)}"
    )


def timeouts_activity(
    monitor: ClientMonitor, start: float, end: float, address: str | None = None
) -> str:
    """The timeouts between start and end, to address if given, each with what the
    client did in the second after it, for a failure message."""
    limit = 5
    timeouts = monitor.events(
        "timed_out",
        start=start,
        end=end,
        addresses=None if address is None else {address},
    )
    if not timeouts:
        return "no timeouts"
    described = [
        f"timeout at {clock(event.at)} on {event.address}, then "
        + second_activity(monitor, event.at)
        for event in timeouts[:limit]
    ]
    if len(timeouts) > limit:
        described.append(f"{len(timeouts) - limit} more timeouts")
    return "; ".join(described)


def _peak_dial_second(
    monitor: ClientMonitor,
    start: float,
    end: float,
    skip: Callable[[_Event], bool] | None,
) -> tuple[int, int, float]:
    """The second between start and end with the most new connections beyond the
    timeouts and reconnects that explain them.

    Each timeout and each connection marked for reconnect from TIMEOUT_FOLLOW_UP
    before the second to its end explains one new connection in it.
    Returns the new connections of that second, the timeouts and reconnects that
    explain them and when it starts.
    The new connections skip accepts are left out.
    """
    dials = sorted(
        event.at
        for event in monitor.events("dial", start=start, end=end)
        if skip is None or not skip(event)
    )
    explanations = sorted(
        event.at
        for kind in ("timed_out", "marked")
        for event in monitor.events(kind, start=start - TIMEOUT_FOLLOW_UP, end=end)
    )
    excess, peak, peak_timeouts, peak_at = 0, 0, 0, start
    first = 0
    for last, at in enumerate(dials):
        # The second that ends with this new connection
        while at - dials[first] >= 1:
            first += 1
        count = last - first + 1
        explained = bisect.bisect_right(explanations, at) - bisect.bisect_left(
            explanations, dials[first] - TIMEOUT_FOLLOW_UP
        )
        if count - explained > excess or not peak:
            excess = count - explained
            peak, peak_timeouts, peak_at = count, explained, dials[first]
    return peak, peak_timeouts, peak_at


def validate_connections(
    monitor: ClientMonitor,
    timeline: Timeline,
    expected_dials: Callable[[_Event], bool] | None = None,
):
    """Bound the new connections and refreshes.

    expected_dials marks the new connections a scenario causes on purpose.
    They are not counted against the stable nodes or in the peak per second.
    The scenario validates them itself.

    Each timeout allows one more new connection to its node, and one more
    topology refresh: the retry of the timed-out command needs a new connection,
    and in a cluster the timeout asks for a refresh.
    Requests merge, and whichever command finds the refresh due runs it, so the
    refreshes are counted against the timeouts rather than by the command that ran
    them.
    The allowance covers the TIMEOUT_FOLLOW_UP after each timeout.
    validate_errors and validate_errors_with_notifications bound the timeouts
    themselves.

    Each connection the client marks for reconnect allows one more new connection
    to its node.
    The SMIGRATED handler marks every in-use connection of each source node,
    also when the node keeps other shards.
    Each of them closes when it is released and connects again on its next use.

    On Redis Software 8.0.16 (CLOSES_BLOCKED_CONNECTIONS_ON_FAILOVER), a stable
    node may also get one new connection for each blocked connection to it that
    dropped without a timeout.

    A node that left the topology and came back starts again with no connections.
    The client reconnects to it only when a worker next sends it a command, so the
    reconnects can come after the steady window started: a consumer of the
    blocking workload visits its queues one at a time.
    In the steady window, the new connections to such a node are not counted up to
    what the client still lacked to it then (see _lacking_to_returned_nodes). They
    restore what it held after the warm-up.
    """
    after_warmup = timeline.warmed_up
    end = timeline.steady_done

    # The nodes that keep their shards must keep their connections. In the drill a
    # failed connect to a returning node tore down the healthy nodes' connections
    # too.
    # The workers' new connections and the ones a topology refresh opens are
    # bounded apart. A refresh asks CLUSTER SLOTS of one node at a time, and opens
    # a connection to it when every worker holds one.
    stable = monitor.stable_nodes(after_warmup, end)
    stable_dials: dict[str, int] = defaultdict(int)
    refresh_dials: dict[str, int] = defaultdict(int)
    for event in monitor.events("dial", start=after_warmup, end=end):
        if expected_dials is None or not expected_dials(event):
            dials = refresh_dials if event.in_refresh else stable_dials
            dials[event.address or ""] += 1
    refreshes = monitor.count("refresh", start=after_warmup, end=end)
    timeouts = monitor.by_address(
        "timed_out", start=after_warmup - TIMEOUT_FOLLOW_UP, end=end
    )
    marked = monitor.by_address(
        "marked", start=after_warmup - TIMEOUT_FOLLOW_UP, end=end
    )
    # The blocked connections the server closed, which their workers reopen. A
    # blocked connection that timed out is the client's own drop, which its timeout
    # allows for.
    closed_blocked: dict[str, int] = defaultdict(int)
    if CLOSES_BLOCKED_CONNECTIONS_ON_FAILOVER:
        for event in monitor.events("drop", start=after_warmup, end=end):
            if event.in_blocking:
                closed_blocked[event.address or ""] += 1
        for event in monitor.events("timed_out", start=after_warmup, end=end):
            if event.in_blocking:
                closed_blocked[event.address or ""] -= 1
    for address in stable:
        closed = max(closed_blocked.get(address, 0), 0)
        timed_out = timeouts.get(address, 0)
        reconnects = marked.get(address, 0)
        allowed = f"at most {STABLE_NODE_DIAL_SLACK}"
        if timed_out:
            allowed += f", plus {timed_out} for its timeouts"
        if reconnects:
            allowed += f", plus {reconnects} connections marked for reconnect"
        if closed:
            allowed += f", plus {closed} blocked connections the server closed"
        dials = stable_dials.get(address, 0)
        assert dials <= STABLE_NODE_DIAL_SLACK + timed_out + reconnects + closed, (
            f"{dials} new connections to node {address}, which kept its shards "
            f"({allowed}); " + timeouts_activity(monitor, after_warmup, end, address)
        )
        assert refresh_dials.get(address, 0) <= refreshes, (
            f"{refresh_dials.get(address, 0)} new connections to node {address} "
            f"from {refreshes} topology refreshes (at most one each)"
        )

    # The client sends a node it dropped no new commands, so it opens no new
    # connections to it beyond the commands in flight.
    dropped_dials = _dials_to_dropped_nodes(monitor, after_warmup, end)
    for address, dials in dropped_dials.items():
        assert dials <= DROPPED_NODE_DIAL_SLACK, (
            f"{dials} new connections to node {address} after the client dropped "
            f"it from its topology (at most {DROPPED_NODE_DIAL_SLACK})"
        )

    peak, peak_timeouts, peak_at = _peak_dial_second(
        monitor, after_warmup, end, expected_dials
    )
    assert peak <= MAX_DIALS_PER_SECOND + peak_timeouts, (
        f"{peak} new connections in one second (at most {MAX_DIALS_PER_SECOND}, "
        f"plus {peak_timeouts} for timeouts and reconnects), at {clock(peak_at)}, in "
        f"{', '.join(phases_at(timeline, peak_at)) or 'no phase'}: "
        + second_activity(monitor, peak_at)
    )

    failed_after_settled = monitor.count(
        "connect_failure", start=timeline.settled, end=end
    ) + monitor.count("dial_failure", start=timeline.settled, end=end)
    assert failed_after_settled == 0, (
        f"{failed_after_settled} failed connects after the client recovered"
    )

    # A timeout just before the steady window can still dial and refresh in it.
    steady_from = timeline.steady_started - TIMEOUT_FOLLOW_UP
    steady_timeouts = monitor.count(
        "timed_out", start=steady_from, end=timeline.steady_done
    )
    steady_dials_by_node = monitor.by_address(
        "dial", start=timeline.steady_started, end=timeline.steady_done
    )
    lacking = _lacking_to_returned_nodes(monitor, timeline)
    restoring = sum(
        min(steady_dials_by_node.get(node, 0), count) for node, count in lacking.items()
    )
    steady_dials = sum(steady_dials_by_node.values()) - restoring
    restored = (
        f", besides {restoring} that restored the connections the client lacked "
        f"to the nodes that came back {lacking}"
        if restoring
        else ""
    )
    assert steady_dials <= MAX_STEADY_DIALS + steady_timeouts, (
        f"{steady_dials} new connections in the steady window "
        f"(at most {MAX_STEADY_DIALS}, plus {steady_timeouts} for timeouts)"
        f"{restored}; " + timeouts_activity(monitor, steady_from, timeline.steady_done)
    )
    # A failed refresh asks for another one.
    steady_refresh_requests = steady_timeouts + monitor.count(
        "refresh_failure", start=steady_from, end=timeline.steady_done
    )
    steady_refreshes = monitor.count(
        "refresh", start=timeline.steady_started, end=timeline.steady_done
    )
    assert steady_refreshes <= steady_refresh_requests, (
        f"{steady_refreshes} topology refreshes in the steady window "
        f"(at most {steady_refresh_requests}, one for each timeout or failed "
        "refresh); " + timeouts_activity(monitor, steady_from, timeline.steady_done)
    )
    steady_changes = monitor.changes_between(
        timeline.steady_started, timeline.steady_done
    )
    assert not steady_changes, (
        f"Topology changes in the steady window: {steady_changes}"
    )

    for name, start, window_end in timeline.operation_windows():
        refreshes = monitor.count("refresh", start=start, end=window_end)
        limit = (window_end - start) / TOPOLOGY_REFRESH_MIN_INTERVAL + REFRESH_SLACK
        assert refreshes <= limit, (
            f"{refreshes} topology refreshes during {name} (at most {limit:.0f})"
        )


def _lacking_to_returned_nodes(
    monitor: ClientMonitor, timeline: Timeline
) -> dict[str, int]:
    """The connections the client lacked when the steady window started, to each
    node that left its topology after the warm-up and came back.

    That is what it held to the node at the end of the warm-up, less what it held
    to it when the steady window started.
    Nodes it lacked nothing to are left out.
    """
    warm = [s for s in monitor.snapshots if s.at <= timeline.warmed_up]
    started = [s for s in monitor.snapshots if s.at <= timeline.steady_started]
    if not warm or not started:
        return {}
    left = {
        node
        for change in monitor.changes_between(
            timeline.warmed_up, timeline.steady_started
        )
        for node in change.removed
    }
    returned = left & warm[-1].primaries & started[-1].primaries
    lacking = {
        node: warm[-1].sockets.get(node, 0) - started[-1].sockets.get(node, 0)
        for node in returned
    }
    return {node: count for node, count in lacking.items() if count > 0}


def _dials_to_dropped_nodes(
    monitor: ClientMonitor, start: float, end: float
) -> dict[str, int]:
    """Count, by node, the dials between start and end to a node the client dropped.

    A dial counts when an earlier snapshot had its node, and neither snapshot
    around the dial has it.
    - The snapshot after the dial matters for a node that rejoins: the client
      dials it before the sampler sees it back.
    - The dials of a topology refresh do not count. A refresh dials the startup
      nodes, a dropped one included, and the refreshes are bounded on their own.
    """
    snapshots = monitor.snapshots
    times = [snapshot.at for snapshot in snapshots]
    first_seen: dict[str, float] = {}
    for snapshot in snapshots:
        for name in snapshot.connections:
            first_seen.setdefault(name, snapshot.at)
    dials: dict[str, int] = defaultdict(int)
    for event in monitor.events("dial", start=start, end=end):
        address = event.address
        if event.in_refresh or address not in first_seen:
            continue
        i = bisect.bisect_right(times, event.at)
        if i == 0 or i == len(snapshots) or first_seen[address] > event.at:
            continue
        if (
            address not in snapshots[i - 1].connections
            and address not in snapshots[i].connections
        ):
            dials[address] += 1
    return dict(dials)


def reconnects_settled(monitor: ClientMonitor, node: str) -> bool:
    """Whether the client stopped opening connections to node: none for the last
    RECONNECT_QUIET_SECONDS.

    A worker reconnects to a node that returned only when it next sends the node
    a command, so the reconnects trickle in after the node is back. The failback
    has settled once they have stopped: they then come before the steady window,
    not in it. A client holds only as many connections to a node as its workers
    use at the same time, so no count of them tells that they are done.
    """
    return not monitor.count(
        "dial", start=_now() - RECONNECT_QUIET_SECONDS, addresses={node}
    )


def missing_connections(snapshot: ClientSnapshot, primaries: frozenset[str]) -> int:
    """The connections the workers still lack to primaries in snapshot.

    Each worker needs one connection to every primary, as it has a key on each.
    """
    return sum(max(0, WORKERS - snapshot.sockets.get(p, 0)) for p in primaries)


def validate_held_connections(monitor: ClientMonitor, timeline: Timeline):
    """The client never holds more connections than the app needs.

    The baseline is what the client held at the end of the warm-up. From then on,
    in every snapshot, the client holds at most the baseline plus slack in total,
    and at most WORKERS plus slack per node. In the steady window it holds at most
    the baseline, less what it held to the primaries that are no longer in its
    topology, and the count stays put. And every new connection after the warm-up
    replaces one that was lost: a client that opens connections without losing
    any keeps more than it needs, whatever the timing.

    The client may hold fewer connections in the steady window than after the
    warm-up. Once it lost connections to a node, it opens to the node only as many
    as its workers use at the same time. A node that gave slots away, or left and
    came back, can need fewer than its warm-up connections. So no lower bound
    applies here: validate_steady_throughput checks that the load is back.

    The warm-up can end before every worker has its connection to every primary:
    a worker connects to a node only when it sends the node a command, and a
    consumer of the blocking workload spends most of its time blocked on one node.
    The connections the workers still lacked then (missing_connections) come
    later without replacing any, so each limit above allows them too.
    The limits also allow the connections to a primary that joined the topology for
    good, as an added node does. Each worker with a key on it needs one new
    connection, which replaces none.
    """
    baseline_snapshots = [s for s in monitor.snapshots if s.at <= timeline.warmed_up]
    assert baseline_snapshots, "No snapshot of the client before the warm-up ended"
    warm = baseline_snapshots[-1]
    baseline = warm.open_sockets
    run = [
        s
        for s in monitor.snapshots
        if timeline.warmed_up < s.at <= timeline.steady_done
    ]
    steady = [s for s in run if s.at >= timeline.steady_started]
    # A node that left the topology for good, as a node left in maintenance does,
    # takes the connections the client held to it along.
    removed = warm.primaries - steady[-1].primaries
    added = steady[-1].primaries - warm.primaries
    steady_baseline = baseline - sum(warm.sockets.get(n, 0) for n in removed)
    missing = missing_connections(warm, warm.primaries)
    steady_missing = missing_connections(warm, warm.primaries - removed)
    joining = WORKERS * len(added)
    new = monitor.count(
        "dial", start=timeline.warmed_up, end=timeline.steady_done
    ) - monitor.count(
        "dial_failure", start=timeline.warmed_up, end=timeline.steady_done
    )
    lost = monitor.count("drop", start=timeline.warmed_up, end=timeline.steady_done)
    peak = max(run, key=lambda s: s.open_sockets)
    logging.info(
        f"Held connections: {baseline} after the warm-up ({steady_baseline} without "
        f"the removed nodes {sorted(removed)}), {missing} short of what the "
        f"workers need, up to {joining} to the added nodes {sorted(added)}, peak "
        f"{peak.open_sockets}, steady "
        f"{min(s.open_sockets for s in steady)}-"
        f"{max(s.open_sockets for s in steady)}; after the warm-up {new} new and "
        f"{lost} lost"
    )

    total_limit = baseline + missing + joining + TOTAL_CONNECTION_SLACK
    node_limit = WORKERS + NODE_CONNECTION_SLACK
    for snapshot in run:
        assert snapshot.open_sockets <= total_limit, (
            f"The client held {snapshot.open_sockets} connections at "
            f"{clock(snapshot.at)}, more than the "
            f"{baseline} it held after the warm-up, plus the {missing} the workers "
            f"still lacked, plus up to {joining} to the added nodes, plus "
            f"{TOTAL_CONNECTION_SLACK}"
        )
        crowded = {n: c for n, c in snapshot.sockets.items() if c > node_limit}
        assert not crowded, (
            f"The client held more than {node_limit} connections to a node at "
            f"{clock(snapshot.at)}: {crowded}"
        )

    low = min(s.open_sockets for s in steady)
    high = max(s.open_sockets for s in steady)
    steady_limit = steady_baseline + steady_missing + joining + TOTAL_CONNECTION_SLACK
    assert high <= steady_limit, (
        f"The client held {low}-{high} connections in the steady window, more than "
        f"the {steady_baseline} it held after the warm-up to the nodes still in its "
        f"topology, plus up to the {steady_missing} the workers still lacked to "
        f"them, plus up to {joining} to the added nodes, plus "
        f"{TOTAL_CONNECTION_SLACK}"
    )
    assert high - low <= STEADY_CONNECTION_DRIFT, (
        f"The held connections still moved between {low} and {high} in the "
        f"steady window"
    )

    assert new <= lost + missing + joining + CHURN_SLACK, (
        f"{new} new connections after the warm-up, but only {lost} were lost, "
        f"the workers lacked {missing} and the added nodes need up to {joining}: "
        f"the client opened {new - lost - missing - joining} more than it needed"
    )


def validate_steady_throughput(
    stats: WorkloadStats, baseline: float, timeline: Timeline
):
    """The load is back: in the steady window, the app runs at least
    MIN_RECOVERED_THROUGHPUT_RATIO of the throughput it had after the warm-up.

    The recovery wait checks the same ratio right after each operation, over a few
    seconds. This check covers the whole steady window, so a client that recovered
    and then lost its pace again fails too.
    """
    steady = stats.throughput(timeline.steady_started, timeline.steady_done)
    assert steady >= MIN_RECOVERED_THROUGHPUT_RATIO * baseline, (
        f"The load did not recover: {steady:.0f} commands/s in the steady window, "
        f"less than {MIN_RECOVERED_THROUGHPUT_RATIO:.0%} of the {baseline:.0f}/s "
        f"after the warm-up"
    )


def validate_process_sockets(
    held: int, port: int, when: str, clients: int = 1
) -> int | None:
    """The process has no sockets to the database beyond the clients' pools.

    Compares what the operating system sees with held, the open sockets in the
    pools of all the process's clients, of which there are clients. Skipped, and
    None returned, without psutil.
    """
    sockets = process_sockets_to(port)
    if sockets is None:
        logging.info(f"psutil is not installed; not checking the sockets {when}")
        return None
    logging.info(f"Sockets to port {port} {when}: {sockets}, in the pools: {held}")
    assert abs(sockets - held) <= NODE_CONNECTION_SLACK * clients, (
        f"The process has {sockets} sockets to port {port} {when}, but the clients' "
        f"pools hold {held}: sockets leaked out of the pools"
    )
    return sockets


def validate_slot_coverage(monitor: ClientMonitor, timeline: Timeline):
    """The client's slot map routes every slot in every snapshot after the warm-up.

    A refresh that keeps a partial map, even briefly, leaves commands with no node
    to go to.
    """
    for snapshot in monitor.snapshots:
        if not timeline.warmed_up < snapshot.at <= timeline.steady_done:
            continue
        assert snapshot.mapped_slots == REDIS_CLUSTER_HASH_SLOTS, (
            f"The client mapped {snapshot.mapped_slots} of {REDIS_CLUSTER_HASH_SLOTS} "
            f"slots at {clock(snapshot.at)}"
        )


def validate_final_state(monitor: ClientMonitor):
    """The client ends the scenario routing every slot to a connected primary.

    Takes the monitor's last snapshot, so call it after the monitor has stopped.
    """
    final = monitor.snapshots[-1]
    disconnected = sorted(p for p in final.primaries if not final.sockets.get(p))
    assert not disconnected, (
        f"The client holds no connected socket to primaries {disconnected} at the end"
    )


def validate_slots(client: RedisCluster | AsyncRedisCluster):
    mapped = _mapped_slots(client)
    assert mapped == REDIS_CLUSTER_HASH_SLOTS, (
        f"The client maps {mapped} of {REDIS_CLUSTER_HASH_SLOTS} slots at the end"
    )
    owners = _slot_owners(client)
    primaries = _primaries(client)
    assert owners == primaries, (
        f"Slot owners {sorted(owners)} differ from the client's primaries "
        f"{sorted(primaries)} at the end"
    )


def validate_notifications_disabled(client: RedisCluster | AsyncRedisCluster):
    """The client runs without maintenance notifications, as the scenarios need."""
    config = client.maint_notifications_config
    assert not (config and config.enabled), (
        "The client has maintenance notifications enabled"
    )
    assert client._oss_cluster_maint_notifications_handler is None, (
        "The client has a maintenance notifications handler"
    )


def validate_standalone_notifications_disabled(client: Redis | AsyncRedis):
    """The standalone client runs without maintenance notifications."""
    pool = client.connection_pool
    assert not pool.maint_notifications_enabled(), (
        "The client has maintenance notifications enabled"
    )
    assert pool._maint_notifications_pool_handler is None, (
        "The client has a maintenance notifications handler"
    )


def validate_joining_node(monitor: ClientMonitor, since: float, end: float, node: str):
    """A node that joins the topology gets only the connections the app needs."""
    dials = monitor.count("dial", start=since, end=end, addresses={node})
    assert dials <= JOINING_NODE_MAX_DIALS, (
        f"{dials} new connections to the joining node {node} "
        f"(at most {JOINING_NODE_MAX_DIALS})"
    )


def throughput_status(stats: WorkloadStats, baseline: float) -> str:
    return (
        f"throughput {stats.recent_throughput():.0f}/s against a baseline of "
        f"{baseline:.0f}/s"
    )


def recovery_status(client, stats: WorkloadStats, baseline: float, node: str) -> str:
    return (
        f"node {node} owns slots: {node in _slot_owners(client)}, "
        + throughput_status(stats, baseline)
    )


def validate_failback_topology(
    monitor: ClientMonitor, timeline: Timeline, enter: Operation, node: str
):
    """The client drops the node once and takes it back once, without flapping."""
    changes = monitor.changes_between(timeline.warmed_up, timeline.steady_done)
    assert [(c.added, c.removed) for c in changes] == [
        (frozenset(), frozenset({node})),
        (frozenset({node}), frozenset()),
    ], f"Expected node {node} to be removed and then added once, got {changes}"
    removed, added = changes
    assert removed.at >= enter.started, (
        f"Node {node} left the client's topology before the maintenance started"
    )
    exit_started = timeline.operations[-1].started
    assert removed.at <= exit_started <= added.at, (
        f"Node {node} rejoined the client's topology before the failback started"
    )


def validate_auth_outage(
    monitor: ClientMonitor, stats: WorkloadStats, outage: AuthOutage, end: float
):
    """The client rides out the AUTH outage without a reconnect loop.

    The outage really happened for the client.
    The rejected handshakes stay within what the app's commands need.
    Once AUTH works again, the node gets only the connections the app needs.

    Each command the app routes to the node while it rejects AUTH runs a handshake
    and fails.
    The client keeps the socket of a rejected handshake, so it dials the node only for
    new connections (validate_outage_keeps_sockets).
    validate_connections leaves the dials of the outage out (AuthOutage.expected_dial).
    A command sent once runs one handshake.
    A pipeline runs one for each command it sends: a cluster pipeline sends its
    commands again one at a time after a failed attempt, and raises only the first
    error.
    AuthOutage counts the rejected handshakes of each app command.

    A retry loop shows instead in one of two ways:
    - handshakes that no failed command made: the client retries on its own.
    - a command with more rejected handshakes than the commands it sends.

    A topology refresh may try the node too and fail over to the next one.
    So the handshakes a refresh makes are not counted.
    """
    started, ended = outage.started(monitor), outage.ended(monitor)
    assert started is not None and ended is not None, (
        f"The returning node {outage.node} never got a handshake from the client, "
        f"so the AUTH outage never started for it"
    )
    # In the drill a refresh failed on the rejected AUTH first ("Topology refresh
    # failed, keeping the current one"), and the client then reported the healthy
    # cluster as unreachable. One node rejecting AUTH must not fail a refresh.
    failed_refreshes = monitor.events(
        "refresh_failure", start=started, end=ended + TRANSITION_MARGIN
    )
    assert not failed_refreshes, (
        f"{len(failed_refreshes)} topology refresh(es) failed during the AUTH outage: "
        + ", ".join(sorted({e.error or "" for e in failed_refreshes}))
    )
    failed_connects = monitor.events(
        "connect_failure", start=started, end=ended, addresses={outage.node}
    )
    # A failed dial fails the connect too, but only a rejected AUTH is the outage's
    rejections = [e for e in failed_connects if e.error == AuthenticationError.__name__]
    rejected = [e for e in rejections if not e.in_refresh]
    auth_errors = sum(1 for e in stats.errors if outage.expected_for(monitor, e))
    # The failed commands whose handshakes the node rejected. A pipeline raises its
    # first error, which need not be the AuthenticationError.
    rejected_commands = [
        e
        for e in stats.errors
        if e.auth_rejections and started <= e.at <= ended + TRANSITION_MARGIN
    ]
    of_failed_commands = sum(e.auth_rejections for e in rejected_commands)
    peak, peak_at = monitor.peak_second("dial", started, ended)
    logging.info(
        f"AUTH outage on {outage.node} for {monitor.name}: "
        f"{outage.rejections(monitor)} rejected handshakes, {len(rejected)} of "
        f"commands and {len(rejections) - len(rejected)} of refreshes, "
        f"{len(failed_connects) - len(rejections)} other failed connects, peak "
        f"{peak} new connections per second, {auth_errors} commands failed with "
        f"AuthenticationError, {of_failed_commands} rejected handshakes made by "
        f"{len(rejected_commands)} failed commands; rejected by caller: "
        f"{outage.callers(monitor)}"
    )
    assert len(rejected) <= of_failed_commands, (
        f"{len(rejected)} rejected handshakes to {outage.node} during the AUTH "
        f"outage, outside topology refreshes, but the commands that failed made "
        f"only {of_failed_commands} of them: the client retries the handshake on "
        f"its own. Rejected handshakes by caller: {outage.callers(monitor)}. Peak "
        f"{peak} new connections per second, at {clock(peak_at)}: "
        + second_activity(monitor, peak_at)
    )
    redialed = [e for e in rejected_commands if e.auth_rejections > e.commands]
    assert not redialed, (
        f"{len(redialed)} command(s) had more rejected handshakes to "
        f"{outage.node} than the commands they send: the client retries the "
        f"handshake for the same command. "
        + "; ".join(
            f"{e.command} at {clock(e.at)}: {e.auth_rejections} rejected handshakes "
            f"for {e.commands} command(s), failed with {e.error_type}"
            for e in redialed[:5]
        )
    )
    validate_joining_node(monitor, ended, end, outage.node)


def validate_outage_keeps_sockets(monitor: ClientMonitor, outage: AuthOutage):
    """A rejected handshake leaves its socket open.

    The client keeps the socket of a handshake the returning node rejects, and runs
    the handshake on it again on its next use. So during the AUTH outage the client
    closes none of its sockets to that node, and dials it only for new connections,
    not once for every rejected handshake.

    A topology refresh closes the clients it built for its queries, so the sockets
    it closes are not counted.
    """
    started, ended = outage.started(monitor), outage.ended(monitor)
    assert started is not None and ended is not None, (
        f"The returning node {outage.node} never got a handshake from the client, "
        f"so the AUTH outage never started for it"
    )
    addresses = {outage.node}
    closed = [
        e
        for e in monitor.events("drop", start=started, end=ended, addresses=addresses)
        if not e.in_refresh
    ]
    dials = [
        e
        for e in monitor.events("dial", start=started, end=ended, addresses=addresses)
        if not e.in_refresh
    ]
    logging.info(
        f"AUTH outage on {outage.node} for {monitor.name}: {len(dials)} dials and "
        f"{len(closed)} closed sockets outside topology refreshes, for "
        f"{outage.rejections(monitor)} rejected handshakes"
    )
    assert not closed, (
        f"{len(closed)} socket(s) to {outage.node} closed during the AUTH outage, "
        f"outside topology refreshes: a rejected handshake must keep its socket for "
        f"the next handshake. Closed at: " + ", ".join(clock(e.at) for e in closed[:5])
    )


@dataclass
class Expectation:
    """What the client must end up seeing after an operation.

    reached(client) tells when the client has caught up with the operation,
    status(client) describes the client for a failure message, and validate runs
    on the monitor and the timeline after the scenario.
    expected_dials marks the new connections the operation causes on purpose.
    validate checks them itself, and validate_connections does not count them.
    expected_errors marks the app errors the operation causes on purpose.
    validate_errors does not count them.
    validate_expected_errors checks them instead: each must happen during an
    operation, and there may be at most max_expected_errors of them.
    """

    reached: Callable[[Any], bool]
    status: Callable[[Any], str]
    validate: Callable[[ClientMonitor, Timeline], None]
    expected_dials: Callable[[_Event], bool] | None = None
    expected_errors: Callable[[CommandError], bool] | None = None
    max_expected_errors: int = 0


def node_removed_expectation(before: set[str]) -> Expectation:
    """The operation takes exactly one node out of the client's topology."""

    def reached(client) -> bool:
        primaries = _primaries(client)
        return len(primaries) == len(before) - 1 and primaries < before

    def status(client) -> str:
        return f"primaries {sorted(_primaries(client))}, before {sorted(before)}"

    def validate(monitor: ClientMonitor, timeline: Timeline):
        changes = monitor.changes_between(timeline.warmed_up, timeline.steady_done)
        assert len(changes) == 1 and not changes[0].added, (
            f"Expected one node to leave the client's topology once, got {changes}"
        )
        assert len(changes[0].removed) == 1 and changes[0].removed < before, (
            f"Expected exactly one of {sorted(before)} to leave, got {changes[0]}"
        )
        final = monitor.snapshots[-1].primaries
        assert final == before - changes[0].removed, (
            f"The client ends with primaries {sorted(final)}, expected "
            f"{sorted(before - changes[0].removed)}"
        )

    return Expectation(reached, status, validate)


def node_added_expectation(before: set[str]) -> Expectation:
    """The operation adds exactly one node to the client's topology."""

    def reached(client) -> bool:
        primaries = _primaries(client)
        return len(primaries) == len(before) + 1 and primaries > before

    def status(client) -> str:
        return f"primaries {sorted(_primaries(client))}, before {sorted(before)}"

    def validate(monitor: ClientMonitor, timeline: Timeline):
        changes = monitor.changes_between(timeline.warmed_up, timeline.steady_done)
        assert len(changes) == 1 and not changes[0].removed, (
            f"Expected one node to join the client's topology once, got {changes}"
        )
        assert len(changes[0].added) == 1 and not changes[0].added & before, (
            f"Expected exactly one node besides {sorted(before)} to join, got "
            f"{changes[0]}"
        )
        final = monitor.snapshots[-1].primaries
        assert final == before | changes[0].added, (
            f"The client ends with primaries {sorted(final)}, expected "
            f"{sorted(before | changes[0].added)}"
        )
        (node,) = changes[0].added
        validate_joining_node(
            monitor, timeline.operations[-1].started, timeline.steady_done, node
        )

    return Expectation(reached, status, validate)


def node_replaced_expectation(before: set[str]) -> Expectation:
    """The operation replaces exactly one node of the topology with a new node.

    The client may see the two changes at once or one after the other.
    """

    def reached(client) -> bool:
        primaries = _primaries(client)
        return len(primaries - before) == 1 and len(before - primaries) == 1

    def status(client) -> str:
        return f"primaries {sorted(_primaries(client))}, before {sorted(before)}"

    def validate(monitor: ClientMonitor, timeline: Timeline):
        changes = monitor.changes_between(timeline.warmed_up, timeline.steady_done)
        added = [node for change in changes for node in change.added]
        removed = [node for change in changes for node in change.removed]
        assert len(added) == 1 and len(removed) == 1, (
            f"Expected one node to leave the client's topology once and one to join "
            f"it once, got {changes}"
        )
        assert removed[0] in before and added[0] not in before, (
            f"Expected one of {sorted(before)} to be replaced by a new node, got "
            f"{changes}"
        )
        expected = (before - set(removed)) | set(added)
        final = monitor.snapshots[-1].primaries
        assert final == expected, (
            f"The client ends with primaries {sorted(final)}, expected "
            f"{sorted(expected)}"
        )
        validate_joining_node(
            monitor, timeline.operations[-1].started, timeline.steady_done, added[0]
        )

    return Expectation(reached, status, validate)


def slots_moved_expectation(before: set[str], slots: dict[int, str]) -> Expectation:
    """The operation moves slots between the nodes, and the nodes stay the same.

    slots is the slot map every client held before the operation.
    reached is true once the client's nodes are unchanged and its slot map differs
    from slots. _wait_for_recovery waits for reached, so after it every client has
    followed the move.
    """

    def reached(client) -> bool:
        return _primaries(client) == before and _slot_map(client) != slots

    def status(client) -> str:
        current = _slot_map(client)
        moved = sum(1 for slot, owner in current.items() if slots.get(slot) != owner)
        return (
            f"primaries {sorted(_primaries(client))}, before {sorted(before)}, "
            f"{moved} slots moved"
        )

    def validate(monitor: ClientMonitor, timeline: Timeline):
        changes = monitor.changes_between(timeline.warmed_up, timeline.steady_done)
        assert not changes, (
            f"Expected the client's topology to keep its nodes, got {changes}"
        )
        final = monitor.snapshots[-1].primaries
        assert final == before, (
            f"The client ends with primaries {sorted(final)}, expected {sorted(before)}"
        )

    return Expectation(reached, status, validate)


def _connected_peers(client: Redis) -> frozenset[str]:
    return frozenset(_snapshot(client).peers)


def _closed_peers(client: Redis) -> dict[str, int]:
    return _snapshot(client).closed_peers


def _peers_status(
    client,
    peers: frozenset[str],
    connected_peers: Callable[[Any], frozenset[str]],
    closed_peers: Callable[[Any], dict[str, int]],
) -> str:
    """Where the standalone client is connected, for a status or failure message.

    It also names the sockets the server closed that the client still holds (see
    ClientSnapshot.closed_peers).
    """
    status = f"connected to {sorted(connected_peers(client))}, before {sorted(peers)}"
    closed = closed_peers(client)
    if closed:
        status += f", sockets the server closed, still in the pool: {closed}"
    return status


def _is_unblocked_by_failover(error: CommandError) -> bool:
    """Whether error is the UNBLOCKED reply of a master that was made a replica."""
    return error.error_type == "ResponseError" and error.message.startswith(
        DEMOTED_MASTER_UNBLOCKED_ERROR
    )


def connections_kept_expectation(
    peers: frozenset[str],
    timeline: Timeline,
    shards: int,
    connected_peers: Callable[[Any], frozenset[str]] = _connected_peers,
    closed_peers: Callable[[Any], dict[str, int]] = _closed_peers,
) -> Expectation:
    """The operation moves data behind the standalone endpoint, and the client
    keeps its connections.

    peers is the set of IPs the client was connected to before the operation.
    The client must stay connected to them.
    timeline is not used. The parameter is there so that both standalone
    expectations take the same arguments.
    shards is the number of shards behind the endpoint before the operation.
    connected_peers(client) returns the IPs the client is connected to, through
    sockets the server still serves.
    closed_peers(client) returns the sockets the server closed that the client still
    holds, by IP. The status names them.
    The defaults read a sync client.
    The async suite passes its own.

    A moved shard's old master is made a replica.
    It answers UNBLOCKED to every command blocked on it, such as a BLPOP.
    The proxy keeps the client's connection.
    The standalone client raises the reply as a ResponseError.
    These errors are expected.
    Each consumer of the blocking workload is blocked on one queue at a time.
    So it gets at most one UNBLOCKED for each shard.

    A command blocked on a moved shard can lose its connection instead.
    The client sends the command again on a new connection.
    These drops are bounded on their own: each consumer loses at most one
    connection for each shard behind the endpoint after the operation.
    A reshard multiplies the shards by the reshard_factor the fault injector
    returns.
    Every other drop counts against NODE_CONNECTION_SLACK.

    A command that times out drops its connection.
    Those drops are not counted: the scenario validates the timeouts themselves.
    The hooks of instrument() record the timeouts.
    """

    def reached(client) -> bool:
        # Nothing to wait for: the client keeps its connections.
        return True

    def status(client) -> str:
        return _peers_status(client, peers, connected_peers, closed_peers)

    def validate(monitor: ClientMonitor, timeline: Timeline):
        start, end = timeline.transition_windows()[-1]
        operation = timeline.operations[-1]
        drops = monitor.events("drop", start=start, end=end)
        timeouts = monitor.events("timed_out", start=start, end=end)
        blocked_drops = sum(event.in_blocking for event in drops)
        blocked_timeouts = sum(event.in_blocking for event in timeouts)
        other_drops = len(drops) - blocked_drops
        other_timeouts = len(timeouts) - blocked_timeouts
        assert other_drops - other_timeouts <= NODE_CONNECTION_SLACK, (
            f"{other_drops} connections dropped during {operation.name} outside a "
            f"blocking command, {other_timeouts} of them by a timeout, which keeps "
            f"them (at most {NODE_CONNECTION_SLACK} more)"
        )
        shards_after = shards * operation.output.get("reshard_factor", 1)
        max_blocked_drops = BLOCKING_CONSUMERS * shards_after
        assert blocked_drops - blocked_timeouts <= max_blocked_drops, (
            f"{blocked_drops} connections dropped during {operation.name} under a "
            f"blocking command, {blocked_timeouts} of them by a timeout (at most "
            f"{max_blocked_drops} more, one for each consumer and each of the "
            f"{shards_after} shards)"
        )
        final = frozenset(monitor.snapshots[-1].peers)
        assert final == peers, (
            f"The client ends connected to {sorted(final)}, expected {sorted(peers)}"
        )

    return Expectation(
        reached,
        status,
        validate,
        expected_errors=_is_unblocked_by_failover,
        max_expected_errors=BLOCKING_CONSUMERS * shards,
    )


def connections_moved_expectation(
    peers: frozenset[str],
    timeline: Timeline,
    shards: int,
    connected_peers: Callable[[Any], frozenset[str]] = _connected_peers,
    closed_peers: Callable[[Any], dict[str, int]] = _closed_peers,
    data_moves: bool = False,
) -> Expectation:
    """The operation moves the standalone endpoint to another node, and the client
    loses its connections.

    peers is the set of IPs the client was connected to before the operation.
    The client reconnects through the endpoint's DNS name, which now points to the
    new node.
    A socket the server closed does not count as connected to the old node.
    An idle connection in the pool keeps such a socket until the client next uses
    it, which can be long after the operation.
    The reconnects are expected dials: validate_connections does not count them,
    and validate checks that the client replaces each lost connection at most once.
    shards is the number of shards behind the endpoint.
    connected_peers(client) returns the IPs the client is connected to, through
    sockets the server still serves.
    closed_peers(client) returns the sockets the server closed that the client still
    holds, by IP. The status names them.
    The defaults read a sync client.
    The async suite passes its own.

    data_moves is set when the operation also moves data.
    A trigger such as maintenance_mode then fails over the moved shards first.
    A moved shard's old master is made a replica.
    It answers UNBLOCKED to every command blocked on it, before the endpoint moves.
    The standalone client raises the reply as a ResponseError.
    These errors are expected, as in connections_kept_expectation.
    Each consumer of the blocking workload gets at most one UNBLOCKED for each shard.
    An operation that only moves the endpoint demotes no master, so it expects none.
    """

    def reached(client) -> bool:
        current = connected_peers(client)
        return bool(current) and not current & peers

    def status(client) -> str:
        return _peers_status(client, peers, connected_peers, closed_peers)

    def expected_dials(event: _Event) -> bool:
        start, end = timeline.transition_windows()[-1]
        return event.kind == "dial" and start <= event.at <= end

    def validate(monitor: ClientMonitor, timeline: Timeline):
        name = timeline.operations[-1].name
        start, end = timeline.transition_windows()[-1]
        drops = monitor.count("drop", start=start, end=end)
        assert drops, f"The client lost no connection during {name}, which drops them"
        dials = monitor.count("dial", start=start, end=end)
        failed = monitor.count("dial_failure", start=start, end=end)
        assert dials - failed <= drops + NODE_CONNECTION_SLACK, (
            f"{dials - failed} new connections during {name}, but only {drops} were "
            f"lost (at most {NODE_CONNECTION_SLACK} more)"
        )
        peak, peak_at = monitor.peak_second("dial", start, end)
        assert peak <= MAX_DIALS_PER_SECOND, (
            f"{peak} new connections in one second during {name} (at most "
            f"{MAX_DIALS_PER_SECOND}), {peak_at - start:.1f}s into it: "
            + second_activity(monitor, peak_at)
        )
        last = monitor.snapshots[-1]
        final = frozenset(last.peers)
        assert final and not final & peers, (
            f"The client ends connected to {sorted(final)}, expected only nodes "
            f"other than {sorted(peers)} after the endpoint moved; sockets the "
            f"server closed, still in the pool: {last.closed_peers}"
        )

    return Expectation(
        reached,
        status,
        validate,
        expected_dials=expected_dials,
        expected_errors=_is_unblocked_by_failover if data_moves else None,
        max_expected_errors=BLOCKING_CONSUMERS * shards if data_moves else 0,
    )


# The effect scenarios: each fault injector effect and the expectation the client
# must meet after it.
# slot-shuffle is not in the table, because its expectation also needs the slot map
# from before the operation. ClusterMaintScenarioBase._effect_expectation builds it.
# The standalone dns_resolution_change effect does not run. As in the SCH-on suite,
# it is skipped until the effect itself is troubleshot and fixed.
CLUSTER_EFFECT_EXPECTATIONS: dict[
    SlotMigrateEffects, Callable[[set[str]], Expectation]
] = {
    SlotMigrateEffects.REMOVE: node_removed_expectation,
    SlotMigrateEffects.ADD: node_added_expectation,
    SlotMigrateEffects.REMOVE_ADD: node_replaced_expectation,
}
CLUSTER_EFFECTS = [*CLUSTER_EFFECT_EXPECTATIONS, SlotMigrateEffects.SLOT_SHUFFLE]
STANDALONE_EFFECT_EXPECTATIONS: dict[
    TopologyChangeStandaloneEffects,
    Callable[..., Expectation],
] = {
    TopologyChangeStandaloneEffects.DATA_MOVEMENT_NO_CONN_DROP: (
        connections_kept_expectation
    ),
    TopologyChangeStandaloneEffects.DATA_MOVEMENT_CONN_DROP: partial(
        connections_moved_expectation, data_moves=True
    ),
    TopologyChangeStandaloneEffects.CONN_DROP: connections_moved_expectation,
}
CLUSTER_EFFECT_PARAMS = _effect_params(_FAULT_INJECTOR_CLIENT_OSS_API, CLUSTER_EFFECTS)
STANDALONE_EFFECT_PARAMS = _effect_params(
    _FAULT_INJECTOR_STANDALONE_CLIENT, list(STANDALONE_EFFECT_EXPECTATIONS)
)


@dataclass
class WorkloadRun:
    """One workload of a scenario, on a client and with a monitor of its own."""

    name: str
    client: Redis | RedisCluster
    monitor: ClientMonitor
    app: ScenarioApp
    baseline: float = 0.0


def collect_failure(failures: list[str], workload: str, check: Callable[[], None]):
    """Run check and add its assertion failure, labeled with workload, to failures.

    The scenario validates every workload, and reports all their failures at once.
    """
    try:
        check()
    except AssertionError as e:
        failures.append(f"[{workload}] {e}")


class MaintScenarioBase(TestPushNotificationsBase):
    """Runs a scenario: the app in the background, operations in the main thread.

    The app runs every workload of workloads at the same time, each on a client and
    with a monitor of its own, so each client is validated on its own.
    A scenario calls _start_app, runs its operations on self._timeline, then calls
    _finish, which runs the steady window, the shared validations and the close.
    _run_operation does all of that after _start_app, for a scenario of one
    operation. _run_effect does it for one fault injector effect.

    The subclasses ClusterMaintScenarioBase and StandaloneMaintScenarioBase supply
    the client-specific parts:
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

    @pytest.fixture(autouse=True)
    def setup_and_cleanup(self, fault_injector_client_oss_api: FaultInjectorClient):
        self._fault_injector = fault_injector_client_oss_api
        self._bdb_name = None
        self._endpoint_config = None
        self._runs: list[WorkloadRun] = []
        self._timeline = Timeline()
        self._db_config: dict[str, Any] = {}
        self._db_port = 0
        self._nodes_in_maintenance: set[int] = set()

        yield

        logging.info("Starting cleanup...")
        try:
            for run in self._runs:
                run.app.stop()
            for run in self._runs:
                run.monitor.stop()
            for run in self._runs:
                run.client.close()
            self._runs = []
        finally:
            # The cluster is shared with the later tests, so it is restored even
            # when stopping the app or closing a client fails.
            if self._bdb_name:
                self.delete_prev_db(self._fault_injector, self._bdb_name)
            for node_id in list(self._nodes_in_maintenance):
                # A scenario that ends with a node in maintenance, or fails before
                # its failback, leaves the node evacuated. The database is gone by
                # now, so take the node out of maintenance without moving shards
                # back; later tests get the whole cluster.
                try:
                    self._node_maintenance("exit", node_id, restore_shards=False)
                except (Exception, pytest.fail.Exception) as e:
                    logging.error(
                        f"Failed to take node {node_id} out of maintenance: {e}"
                    )
            logging.info("Cleanup finished")

    def _start_app(
        self,
        monkeypatch,
        db_config: dict[str, Any],
        **client_kwargs,
    ) -> list[WorkloadRun]:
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
        self._endpoint_config = self.create_db(self._fault_injector, db_config)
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
            self._runs.append(self._new_run(name, **client_kwargs))

        self._timeline = Timeline()
        for run in self._runs:
            run.monitor.start()
            run.app.start()
        time.sleep(WARMUP_SECONDS)
        self._wait_for_warm_pools()
        self._timeline.warmed_up = _now()
        for run in self._runs:
            run.baseline = run.app.stats.recent_throughput()
            logging.info(
                f"[{run.name}] Warmed up: primaries "
                f"{sorted(_primaries(run.client))}, {run.baseline:.0f} ops/s"
            )
        self._validate_process_sockets("after the warm-up")
        return self._runs

    def _wait_for_warm_pools(self):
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
            time.sleep(1)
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
        run: WorkloadRun,
        expected_errors: Callable[[CommandError], bool] | None,
    ):
        """Check the app's errors; see validate_errors."""
        validate_errors(run.app.stats, self._timeline, expected_errors)

    def _new_client(self, **client_kwargs) -> Redis | RedisCluster:
        """A client of the database with maintenance notifications disabled."""
        raise NotImplementedError

    def _worker_keys(
        self, client: Redis | RedisCluster, prefix: str, index: int
    ) -> list[str]:
        """The keys of worker number index (of WORKERS), named with prefix."""
        raise NotImplementedError

    def _validate_client_state(self, run: WorkloadRun):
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

    def _new_run(self, workload: str, **client_kwargs) -> WorkloadRun:
        monitor = ClientMonitor(
            lambda: _snapshot(client),
            workload,
            lambda: request_rtts(_client_connections(client)),
        )
        with bound_to(monitor):
            client = self._new_client(**client_kwargs)
        app = ScenarioApp(
            client,
            WORKLOAD_CLASSES[workload](),
            [
                self._worker_keys(client, f"maint_{workload}_{index}", index)
                for index in range(WORKERS)
            ],
            monitor,
        )
        return WorkloadRun(workload, client, monitor, app)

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

    def _wait_for_recovery(
        self,
        condition: Callable[[Redis | RedisCluster], bool],
        status: Callable[[WorkloadRun], str],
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
            time.sleep(1)
        self._log_summaries()
        pytest.fail(
            f"No recovery within {RECOVERY_TIMEOUT}s after "
            f"{self._timeline.operations[-1].name}: "
            + "; ".join(f"[{run.name}] {status(run)}" for run in pending)
        )

    def _finish(
        self,
        expected_errors: Callable[[CommandError], bool] | None = None,
        validate_run: Callable[[WorkloadRun], None] | None = None,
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
        time.sleep(STEADY_SECONDS)
        timeline.steady_done = _now()
        for run in runs:
            run.app.stop()
        for run in runs:
            run.monitor.stop()

        failures: list[str] = []
        for run in runs:
            log_summary(run.name, run.monitor, run.app.stats, timeline)

            def check(run=run):
                with bound_to(run.monitor):
                    self._validate_errors(run, expected_errors)
                    run.app.validate()
                    validate_connections(run.monitor, timeline, expected_dials)
                    validate_held_connections(run.monitor, timeline)
                    validate_steady_throughput(run.app.stats, run.baseline, timeline)
                    self._validate_client_state(run)
                if validate_run is not None:
                    validate_run(run)

            collect_failure(failures, run.name, check)
        collect_failure(
            failures, "all", lambda: self._validate_process_sockets("at the end")
        )

        for run in runs:
            with bound_to(run.monitor):
                run.client.close()
            open_after_close = _open_sockets(run.client)
            if open_after_close:
                failures.append(
                    f"[{run.name}] {open_after_close} socket(s) still open after "
                    f"close()"
                )
        self._runs = []
        process_after_close = process_sockets_to(self._db_port)
        if process_after_close:
            failures.append(
                f"[all] The process still has {process_after_close} sockets to port "
                f"{self._db_port} after close()"
            )
        if unattributed_events:
            failures.append(
                f"[all] Hook events no client was bound for, so no monitor counted "
                f"them: {dict(unattributed_events)}"
            )
        if failures:
            pytest.fail("\n".join(failures))

    def _track_failed_enter(self, action_id: str, key: str = "node_id"):
        """Hand the node of a failed 'enter' to the cleanup.

        An 'enter' that fails may have put its node in maintenance already. The
        fault injector names that node in the output of the failed action.
        key is the name of the output field that holds the node.
        """
        try:
            status = self._fault_injector.get_action_status(action_id)
        except Exception as e:
            logging.error(f"Failed to read the node of the failed maintenance: {e}")
            return
        node_id = (status.get("output") or {}).get(key)
        if node_id is not None:
            self._nodes_in_maintenance.add(node_id)

    def _node_maintenance(
        self,
        mode: Literal["enter", "exit"],
        node_id: int | None = None,
        restore_shards: bool = True,
    ) -> dict:
        action_id = self._fault_injector.node_maintenance(
            self._endpoint_config,
            mode,
            node_id=node_id,
            active_timeout=NODE_MAINTENANCE_ACTIVE_TIMEOUT,
            restore_shards=restore_shards,
        )
        try:
            result = self._fault_injector.get_operation_result(
                action_id, timeout=NODE_MAINTENANCE_OP_TIMEOUT
            )
        except pytest.fail.Exception:
            if mode == "enter":
                self._track_failed_enter(action_id)
            raise
        logging.info(f"node_maintenance {mode} result: {result}")
        output = result.get("output", {})
        if mode == "enter":
            self._nodes_in_maintenance.add(output["node_id"])
        else:
            self._nodes_in_maintenance.discard(node_id)
        return output

    def _run_trigger(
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
        action_id = self._fault_injector.trigger_effect(
            self._endpoint_config, effect, trigger
        )
        try:
            result = self._fault_injector.get_operation_result(
                action_id, timeout=NODE_MAINTENANCE_OP_TIMEOUT
            )
        except pytest.fail.Exception:
            if trigger == "maintenance_mode":
                self._track_failed_enter(action_id, key="source_node")
            raise
        logging.info(f"{effect.value} {trigger} result: {result}")
        output = result.get("output", {})
        if output.get("maintenance_mode") == "on":
            self._nodes_in_maintenance.add(output["source_node"])
        return output

    def _run_operation(self, name: str, operate: Callable[[set[str]], Expectation]):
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
            expectation = operate(before)
        op.settled = self._wait_for_recovery(
            expectation.reached,
            lambda run: (
                f"{expectation.status(run.client)}, "
                + throughput_status(run.app.stats, run.baseline)
            ),
        )
        for run in self._runs:
            logging.info(f"[{run.name}] After {name}: {expectation.status(run.client)}")
        logging.info(f"Operating for {self.operate_seconds}s")
        time.sleep(self.operate_seconds)

        def validate_run(run: WorkloadRun):
            expectation.validate(run.monitor, timeline)
            if expectation.expected_errors is not None:
                validate_expected_errors(
                    run.app.stats,
                    timeline,
                    expectation.expected_errors,
                    expectation.max_expected_errors,
                )

        self._finish(
            expectation.expected_errors,
            validate_run,
            expectation.expected_dials,
        )

    def _run_effect(
        self,
        effect: SlotMigrateEffects | TopologyChangeStandaloneEffects,
        trigger: str,
    ):
        """Run one fault injector effect, caused by trigger, as the scenario's
        only operation. See _run_operation."""

        def operate(before: set[str]) -> Expectation:
            # Built before the trigger runs, so it records what the client saw
            # before the effect.
            expectation = self._effect_expectation(effect, before)
            self._timeline.operations[-1].output = self._run_trigger(effect, trigger)
            return expectation

        self._run_operation(f"{effect.value} by {trigger}", operate)


class ClusterMaintScenarioBase(MaintScenarioBase):
    """Runs a scenario against cluster clients (the OSS Cluster API)."""

    def _new_client(self, dynamic_startup_nodes: bool = True) -> RedisCluster:
        client = get_cluster_client_maint_notifications(
            endpoints_config=self._endpoint_config,
            enable_maintenance_notifications=False,
            dynamic_startup_nodes=dynamic_startup_nodes,
        )
        validate_notifications_disabled(client)
        return client

    def _worker_keys(self, client: RedisCluster, prefix: str, index: int) -> list[str]:
        return keys_on_every_primary(
            client, prefix=prefix, index=index, workers=WORKERS
        )

    def _validate_client_state(self, run: WorkloadRun):
        validate_slot_coverage(run.monitor, self._timeline)
        validate_final_state(run.monitor)
        validate_slots(run.client)
        assert run.client.ping(target_nodes=RedisCluster.PRIMARIES), (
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


class StandaloneMaintScenarioBase(MaintScenarioBase):
    """Runs a scenario against standalone clients.

    A standalone database has one proxy endpoint and no OSS Cluster API.
    The client connects by the endpoint's DNS name. With maintenance notifications
    disabled, DNS is the only way the client learns that the endpoint moved to
    another node.
    """

    def _new_client(self) -> Redis:
        dns_name = self._endpoint_config["raw_endpoints"][0].get("dns_name")
        assert dns_name, (
            f"The database endpoint has no DNS name: {self._endpoint_config}"
        )
        client = get_standalone_client_maint_notifications(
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

    def _validate_client_state(self, run: WorkloadRun):
        validate_final_state(run.monitor)
        assert run.client.ping(), "The endpoint did not answer PING at the end"

    def _common_peers(self) -> frozenset[str]:
        """The IPs every client is connected to; they must all be the same."""
        peers = {run.name: frozenset(_snapshot(run.client).peers) for run in self._runs}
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
        )
