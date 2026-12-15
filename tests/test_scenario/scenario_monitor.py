"""The timeline, the client monitor and the client-side fault hooks of the cluster
and standalone scenario tests.

The timeline records the operations the main thread runs. The monitor records every
new connection, failed connect and topology refresh of the client, and samples its
primaries and connections per node every MONITOR_INTERVAL_SECONDS.
A standalone client has one endpoint. The monitor treats it as the client's only
primary.
The async scenario tests reuse all of it, with their own sampler and instrumentation
in tests/test_asyncio/test_scenario/async_scenario_monitor.py.
"""

from collections import Counter, defaultdict
from contextlib import contextmanager
from contextvars import ContextVar
import logging
import os
import socket
import statistics
import struct
import threading
import time
import traceback
from dataclasses import dataclass, field
from threading import Thread
from typing import (
    TYPE_CHECKING,
    Callable,
    Iterator,
)

try:
    import psutil
except ImportError:
    # Only the cross-check of the process's sockets needs it. It is listed in
    # tests/test_scenario/requirements.txt.
    psutil = None

from redis import Redis, RedisCluster
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio import RedisCluster as AsyncRedisCluster
from redis.cluster import NodesManager
from redis.connection import (
    AbstractConnection,
    Connection,
    MaintNotificationsAbstractConnection,
    SSLConnection,
)
from redis.exceptions import AuthenticationError, MovedError, TimeoutError
from redis.maint_notifications import MaintNotificationsPoolHandler
from redis.utils import SENTINEL

if TYPE_CHECKING:
    from tests.test_scenario.scenario_workloads import CommandError


# How often the monitor samples the client's primaries and connections. New
# connections and refreshes are recorded as they happen, not sampled.
MONITOR_INTERVAL_SECONDS = 0.1
# Every how many samples the monitor also records the round-trip time of the
# client's sockets: once a second. Each record reads the TCP state of every socket,
# so the monitor does it less often than the other samples.
RTT_SAMPLE_EVERY = 10
# Seconds around each operation during which connection and timeout errors are
# allowed.
TRANSITION_MARGIN = 5
# How long the returning node rejects AUTH in the AUTH outage scenario. The drill's
# node rejected it for about 50 seconds.
AUTH_OUTAGE_SECONDS = 20
AUTH_REJECTED_MESSAGE = "invalid username-password pair"


def _now() -> float:
    return time.monotonic()


# What to add to a _now() timestamp to get the wall-clock time
_MONOTONIC_TO_WALL = time.time() - time.monotonic()


def clock(at: float) -> str:
    """The wall-clock time of the _now() timestamp at, as the log prints it.

    Failure messages use it, so a time in a message can be found in the client log
    and in the server logs.
    """
    wall = at + _MONOTONIC_TO_WALL
    millis = int(wall % 1 * 1000)
    return f"{time.strftime('%H:%M:%S', time.localtime(wall))}.{millis:03d}"


# The timeline: the scenario's operations, run by the main thread.


@dataclass
class Operation:
    """One maintenance operation of a scenario.

    started and done bracket the fault injector call. settled is when the client
    had caught up with the operation, if the scenario waited for that.
    output is the output the fault injector returned for an effect, for example
    the reshard_factor of a reshard.
    """

    name: str
    started: float
    done: float | None = None
    settled: float | None = None
    output: dict = field(default_factory=dict)

    @property
    def end(self) -> float:
        if self.settled is not None:
            return self.settled
        return self.done if self.done is not None else _now()


@dataclass
class Timeline:
    started: float = field(default_factory=_now)
    warmed_up: float = 0.0
    operations: list[Operation] = field(default_factory=list)
    steady_started: float = 0.0
    steady_done: float = 0.0

    @contextmanager
    def operation(self, name: str) -> Iterator[Operation]:
        operation = Operation(name, _now())
        self.operations.append(operation)
        logging.info(f"Operation {name} started")
        yield operation
        operation.done = _now()
        logging.info(
            f"Operation {name} done in {operation.done - operation.started:.1f}s"
        )

    @property
    def settled(self) -> float:
        """When the client had caught up with the last operation."""
        return self.operations[-1].end

    def transition_windows(self) -> list[tuple]:
        return [
            (op.started - TRANSITION_MARGIN, op.end + TRANSITION_MARGIN)
            for op in self.operations
        ]

    def in_transition(self, at: float) -> bool:
        return any(start <= at <= end for start, end in self.transition_windows())

    def operation_windows(self) -> list[tuple]:
        """(name, start, end) of each operation up to the start of the next one."""
        starts = [op.started for op in self.operations[1:]] + [self.steady_started]
        return [(op.name, op.started, end) for op, end in zip(self.operations, starts)]

    def phases(self) -> list[tuple]:
        """(name, start, end) of every phase, for the summary.

        Before the steady window starts, the phases end now, so a scenario that
        fails early can log its summary.
        """
        phases = [("warm-up", self.started, self.warmed_up)]
        last_end = self.steady_started or _now()
        starts = [op.started for op in self.operations[1:]] + [last_end]
        for op, next_start in zip(self.operations, starts):
            phases.append((op.name, op.started, op.end))
            phases.append((f"after {op.name}", op.end, next_start))
        if self.steady_started:
            phases.append(("steady", self.steady_started, self.steady_done))
        return phases


# The monitor: what the client does while the app runs.


@dataclass
class _Event:
    at: float
    kind: str
    address: str | None = None
    error: str | None = None
    # Whether a topology refresh (NodesManager.initialize) recorded the event
    in_refresh: bool = False
    # Whether a blocking command, such as a BLPOP, was running when it was recorded
    in_blocking: bool = False


@dataclass(frozen=True)
class ClientSnapshot:
    at: float
    primaries: frozenset[str]
    # node name -> connections the node's pool holds, and how many of them are
    # connected
    connections: dict[str, int]
    sockets: dict[str, int]
    # connected sockets of every node and startup node pool
    open_sockets: int
    # slots the client's slot map routes to a node; 0 for a standalone client
    mapped_slots: int
    # peer IP -> connected sockets the server still serves. Filled only for a
    # standalone client.
    # An endpoint rebind moves the connections to another node's IP.
    # The counts by endpoint name above cannot show that.
    peers: dict[str, int] = field(default_factory=dict)
    # peer IP -> sockets the server closed, which the client still holds. The
    # client finds out only when it next uses one, so an idle connection in the
    # pool can keep the old IP long after the server closed it.
    closed_peers: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class TopologyChange:
    at: float
    added: frozenset[str]
    removed: frozenset[str]


class ClientMonitor:
    """What the client does while the app runs.

    Two sources feed it. The hooks installed by instrument() record every TCP dial
    (Connection._connect, with a failed TLS handshake counted as a failed dial),
    every failed connect including the handshake
    (connect_check_health), every close of a connected socket (disconnect), every
    MOVED reply, by the node that sent it (NodesManager.move_slot), and every
    topology refresh (NodesManager.initialize) of the client. A sampler takes
    a ClientSnapshot of the client every MONITOR_INTERVAL_SECONDS and records when
    its primaries change.

    The hooks are installed on the classes, so they see every client of the
    process. They record into the monitor that current_monitor names, which the
    threads or tasks working for this monitor's client set with bound_to(). name
    labels the client in the log.

    The hooks of instrument() also record a "timed_out" event for every command
    attempt that timed out (send_packed_command and read_response).

    They also record a "marked" event for every connected connection the client
    marks for reconnect (mark_for_reconnect), unless it is already marked.
    Such a connection closes when it is released and connects again on its next
    use, so each mark is one planned new connection.

    The monitor also records round-trip times, by the IP of the node.
    - "handshake": the hooks record the TCP handshake of every new connection
      (record_handshake). It measures the network alone.
    - "request": every RTT_SAMPLE_EVERY samples, the sampler records the smoothed
      round-trip time of every socket that request_rtts() returns. It includes how
      long the server took to answer.
    A slowdown with the same handshake time but a longer request time is on the
    server. A longer handshake time is on the network.
    """

    def __init__(
        self,
        snapshot: Callable[[], ClientSnapshot],
        name: str = "",
        request_rtts: Callable[[], dict[str, list[float]]] | None = None,
    ):
        self.name = name
        self._snapshot = snapshot
        self._request_rtts = request_rtts
        self._lock = threading.Lock()
        self._events: list[_Event] = []
        # (when, "handshake" or "request", node IP, round-trip time in ms)
        self._rtts: list[tuple[float, str, str, float]] = []
        self._observations = 0
        self.snapshots: list[ClientSnapshot] = []
        self.topology_changes: list[TopologyChange] = []
        self._stop = threading.Event()
        self._sampler: Thread | None = None

    def record(
        self,
        kind: str,
        address: str | None = None,
        error=None,
        in_refresh: bool = False,
        in_blocking: bool = False,
    ):
        event = _Event(
            _now(),
            kind,
            address,
            None if error is None else type(error).__name__,
            in_refresh,
            in_blocking,
        )
        with self._lock:
            self._events.append(event)

    def record_rtt(self, kind: str, ip: str, rtt_ms: float):
        """Record a round-trip time of kind ("handshake" or "request") to ip."""
        with self._lock:
            self._rtts.append((_now(), kind, ip, rtt_ms))

    def rtt_by_peer(self, kind: str, start: float, end: float) -> dict[str, float]:
        """The median round-trip time of kind to each node IP between start and
        end, in ms."""
        by_peer: dict[str, list[float]] = defaultdict(list)
        with self._lock:
            for at, rtt_kind, ip, rtt_ms in self._rtts:
                if rtt_kind == kind and start <= at <= end:
                    by_peer[ip].append(rtt_ms)
        return {
            ip: round(statistics.median(rtts), 1)
            for ip, rtts in sorted(by_peer.items())
        }

    def observe(self):
        """Take a snapshot of the client and record a change of its primaries.

        Every RTT_SAMPLE_EVERY calls, also record the request round-trip times.
        """
        snapshot = self._snapshot()
        self._observations += 1
        if (
            self._request_rtts is not None
            and self._observations % RTT_SAMPLE_EVERY == 0
        ):
            samples = [
                (snapshot.at, "request", ip, rtt_ms)
                for ip, rtts in self._request_rtts().items()
                for rtt_ms in rtts
            ]
            with self._lock:
                self._rtts.extend(samples)
        previous = self.snapshots[-1] if self.snapshots else None
        self.snapshots.append(snapshot)
        if previous is None or snapshot.primaries == previous.primaries:
            return
        change = TopologyChange(
            snapshot.at,
            snapshot.primaries - previous.primaries,
            previous.primaries - snapshot.primaries,
        )
        self.topology_changes.append(change)
        logging.info(
            f"[{self.name}] Client topology changed: added {sorted(change.added)}, "
            f"removed {sorted(change.removed)}"
        )

    def start(self):
        self.observe()
        self._sampler = Thread(target=self._sample, name="client_monitor", daemon=True)
        self._sampler.start()

    def _sample(self):
        while not self._stop.wait(MONITOR_INTERVAL_SECONDS):
            self.observe()

    def stop(self):
        self._stop.set()
        if self._sampler is not None:
            self._sampler.join()
            self._sampler = None

    def events(
        self,
        kind: str,
        start: float = 0.0,
        end: float = float("inf"),
        addresses: set[str] | None = None,
    ) -> list[_Event]:
        with self._lock:
            return [
                e
                for e in self._events
                if e.kind == kind
                and start <= e.at <= end
                and (addresses is None or e.address in addresses)
            ]

    def count(self, kind: str, **kwargs) -> int:
        return len(self.events(kind, **kwargs))

    def peak_second(
        self,
        kind: str,
        start: float,
        end: float,
        skip: Callable[[_Event], bool] | None = None,
    ) -> tuple[int, float]:
        """The most events of kind in any one second between start and end, and
        when that second starts. The events skip accepts are left out."""
        times = sorted(
            event.at
            for event in self.events(kind, start=start, end=end)
            if skip is None or not skip(event)
        )
        peak, peak_at = 0, start
        first = 0
        for last, at in enumerate(times):
            # The second that ends with this event.
            while at - times[first] >= 1:
                first += 1
            if last - first + 1 > peak:
                peak, peak_at = last - first + 1, times[first]
        return peak, peak_at

    def by_address(self, kind: str, start: float, end: float) -> dict[str, int]:
        counts: dict[str, int] = defaultdict(int)
        for event in self.events(kind, start=start, end=end):
            counts[event.address or ""] += 1
        return dict(counts)

    def stable_nodes(self, start: float, end: float) -> set[str]:
        """The nodes that were primaries in every snapshot between start and end."""
        snapshots = [s for s in self.snapshots if start <= s.at <= end]
        if not snapshots:
            return set()
        return set(frozenset.intersection(*(s.primaries for s in snapshots)))

    def changes_between(self, start: float, end: float) -> list[TopologyChange]:
        return [c for c in self.topology_changes if start <= c.at <= end]


# The monitor of the client the current thread or task works for. Each client of a
# scenario has its own monitor, and the class-level hooks of instrument() record
# into the one named here. A new thread starts with no value; a new task inherits
# the value of the task that created it, so the client's own background tasks are
# counted for it too.
current_monitor: ContextVar[ClientMonitor | None] = ContextVar(
    "current_monitor", default=None
)
# Hook events no monitor was bound for, by kind. instrument() resets it.
unattributed_events: dict[str, int] = defaultdict(int)
# Whether the current thread or task runs a topology refresh. The initialize hooks
# set it, and every event recorded meanwhile is marked with it, so the connects a
# refresh makes are told apart from the ones commands make. A task the refresh
# creates inherits it.
in_refresh: ContextVar[bool] = ContextVar("in_refresh", default=False)
# Whether the current thread or task runs a blocking command. The blocking workload
# sets it around a BLPOP, and every event recorded meanwhile is marked with it, so
# the connections a blocked command loses are told apart from the others.
in_blocking: ContextVar[bool] = ContextVar("in_blocking", default=False)
# The connections the current thread or task dropped outside a topology refresh,
# while counting_drops counts them. None outside counting_drops.
dropped_meanwhile: ContextVar[list[int] | None] = ContextVar(
    "dropped_meanwhile", default=None
)


@contextmanager
def counting_drops() -> Iterator[list[int]]:
    """Count the connections the current thread or task drops meanwhile, outside a
    topology refresh. The count is in the first item of the list it yields.

    A command whose connection dropped may have been sent again by the client.
    The server may have applied the first attempt before the reply was lost.
    So a write may have been applied once for every drop, plus once for the
    attempt that succeeded.
    """
    drops = [0]
    token = dropped_meanwhile.set(drops)
    try:
        yield drops
    finally:
        dropped_meanwhile.reset(token)


@contextmanager
def bound_to(monitor: ClientMonitor) -> Iterator[None]:
    """Record the hook events of the current thread or task into monitor."""
    token = current_monitor.set(monitor)
    try:
        yield
    finally:
        current_monitor.reset(token)


def record(kind: str, address: str | None = None, error=None):
    """Record a hook event into the monitor of the current thread or task."""
    refreshing_now = in_refresh.get()
    if kind == "drop" and not refreshing_now:
        drops = dropped_meanwhile.get()
        if drops is not None:
            drops[0] += 1
    monitor = current_monitor.get()
    if monitor is None:
        unattributed_events[kind] += 1
        return
    monitor.record(kind, address, error, refreshing_now, in_blocking.get())


@contextmanager
def refreshing() -> Iterator[None]:
    """Mark the hook events of the current thread or task as a refresh's."""
    token = in_refresh.set(True)
    try:
        yield
    finally:
        in_refresh.reset(token)


@contextmanager
def blocking_command() -> Iterator[None]:
    """Mark the hook events of the current thread or task as a blocking command's."""
    token = in_blocking.set(True)
    try:
        yield
    finally:
        in_blocking.reset(token)


# The attempts of each command that timed out, which instrument() feeds.
# With maintenance notifications on, also when the client relaxed the timeout of
# each connection, which instrument_notifications() feeds.


# struct tcp_info of Linux (linux/tcp.h), up to tcpi_total_retrans: 8 one-byte
# fields, then 24 four-byte ones.
_TCP_INFO = struct.Struct("=8B24I")
# The TCP states of linux/tcp_states.h, by number.
_TCP_STATES = {
    1: "ESTABLISHED",
    2: "SYN_SENT",
    3: "SYN_RECV",
    4: "FIN_WAIT1",
    5: "FIN_WAIT2",
    6: "TIME_WAIT",
    7: "CLOSE",
    8: "CLOSE_WAIT",
    9: "LAST_ACK",
    10: "LISTEN",
    11: "CLOSING",
}
# The states of a socket whose peer closed its side.
_PEER_CLOSED_STATES = frozenset({"CLOSE", "CLOSE_WAIT", "LAST_ACK", "CLOSING"})


@dataclass(frozen=True)
class TcpInfo:
    """The kernel's TCP state of a connection's socket (Linux TCP_INFO).

    state is the TCP state, such as ESTABLISHED or CLOSE_WAIT.
    unacked is how many sent segments the server has not acknowledged yet.
    retransmits is how many retransmission timeouts in a row the oldest of them
    hit.
    lost is how many of them the kernel counts as lost.
    retrans is how many of them it retransmitted.
    total_retrans is every retransmit in the connection's life.
    rtt_ms is the smoothed round-trip time.
    last_data_recv_ms is how long ago data last came from the server.
    last_ack_recv_ms is how long ago an acknowledgement last came.
    """

    state: str
    unacked: int
    retransmits: int
    lost: int
    retrans: int
    total_retrans: int
    rtt_ms: float
    last_data_recv_ms: int
    last_ack_recv_ms: int

    @property
    def network_loss(self) -> bool:
        """Whether the server had not acknowledged everything the client sent.

        A server whose process stalls still has its kernel acknowledge the
        command, so the stall leaves nothing unacknowledged.
        A command still unacknowledged when the socket timeout fires, with round
        trips of tens of milliseconds, was lost on the network, or its
        acknowledgement was.
        A reply lost on the network leaves no trace here: the server
        retransmits it, not the client.
        """
        return self.unacked > 0

    @property
    def server_closed(self) -> bool:
        """Whether the server closed its side of the connection."""
        return self.state in _PEER_CLOSED_STATES

    def __str__(self) -> str:
        return (
            f"TCP: state {self.state}, unacked {self.unacked}, retransmits "
            f"{self.retransmits}, "
            f"lost {self.lost}, retransmitted {self.retrans}, total retransmits "
            f"{self.total_retrans}, rtt {self.rtt_ms:.1f}ms, last data received "
            f"{self.last_data_recv_ms}ms ago, last ACK received "
            f"{self.last_ack_recv_ms}ms ago"
        )


def _socket_of(connection):
    """The socket of a sync or async connection, or None if it has none."""
    writer = getattr(connection, "_writer", None)
    if writer is not None:
        return writer.transport.get_extra_info("socket")
    return getattr(connection, "_sock", None)


def tcp_info(connection) -> TcpInfo | None:
    """The TCP state of the socket of connection.

    None if the connection has no socket, or the platform has no TCP_INFO (it is
    Linux only).
    """
    return sock_tcp_info(_socket_of(connection))


def sock_tcp_info(sock) -> TcpInfo | None:
    """The TCP state of sock; see tcp_info."""
    option = getattr(socket, "TCP_INFO", None)
    if sock is None or option is None:
        return None
    try:
        raw = sock.getsockopt(socket.IPPROTO_TCP, option, _TCP_INFO.size)
    except OSError:
        return None
    if len(raw) < _TCP_INFO.size:
        return None
    fields = _TCP_INFO.unpack_from(raw)
    return TcpInfo(
        state=_TCP_STATES.get(fields[0], str(fields[0])),
        unacked=fields[12],
        retransmits=fields[2],
        lost=fields[14],
        retrans=fields[15],
        total_retrans=fields[31],
        rtt_ms=fields[23] / 1000,
        last_data_recv_ms=fields[19],
        last_ack_recv_ms=fields[20],
    )


def request_rtts(connections: list) -> dict[str, list[float]]:
    """The smoothed round-trip time of each socket of connections that the server
    still serves, in ms, by the IP of the node.

    The server acknowledges a command with its reply, so the time includes how long
    the server took to answer.
    A reply slower than the server's delayed-ACK timeout (about 40 ms on Linux)
    comes after a bare ACK, so the time leaves such a reply out.
    Works for sync and async connections.
    """
    rtts: dict[str, list[float]] = defaultdict(list)
    for conn in connections:
        sock = _socket_of(conn)
        if sock is None:
            continue
        try:
            ip = sock.getpeername()[0]
        except OSError:
            # Another thread closed the socket meanwhile.
            continue
        tcp = sock_tcp_info(sock)
        if tcp is not None and tcp.rtt_ms and not tcp.server_closed:
            rtts[ip].append(tcp.rtt_ms)
    return dict(rtts)


def record_handshake(sock):
    """Record the round-trip time of sock, just connected, into the monitor of the
    current thread or task.

    The kernel takes its first sample from the SYN and its SYN-ACK. The server's
    kernel answers the SYN, so the time measures the network alone.
    An async TLS connection has also done its TLS handshake by then, which adds a
    little server work.
    """
    monitor = current_monitor.get()
    if monitor is None or sock is None:
        return
    try:
        ip = sock.getpeername()[0]
    except OSError:
        return
    tcp = sock_tcp_info(sock)
    if tcp is not None and tcp.rtt_ms:
        monitor.record_rtt("handshake", ip, tcp.rtt_ms)


# The TCP state of the socket the current thread or task dropped last, with the id
# of its connection. A timeout drops the connection before the hooks of instrument()
# see the TimeoutError, so the disconnect hooks keep the state for
# record_timed_out.
dropped_socket_state: ContextVar[tuple[int, TcpInfo | None] | None] = ContextVar(
    "dropped_socket_state", default=None
)


def record_socket_state(connection):
    """Keep the TCP state of the socket of connection, which is dropped next."""
    dropped_socket_state.set((id(connection), tcp_info(connection)))


def _timed_out_socket_state(connection) -> TcpInfo | None:
    """The TCP state of the socket the current command timed out on.

    The socket of connection if it is still connected, else the state the
    disconnect hook kept.
    """
    if _socket_of(connection) is not None:
        return tcp_info(connection)
    dropped = dropped_socket_state.get()
    if dropped is None or dropped[0] != id(connection):
        return None
    dropped_socket_state.set(None)
    return dropped[1]


@dataclass(frozen=True)
class TimedOutAttempt:
    """One attempt of a command that timed out on connection.

    sent is when the attempt was sent on the connection, or None if it was not
    sent there.
    at is when it timed out.
    in_refresh is whether a topology refresh the command ran timed out, and not
    the command itself.
    tcp is the TCP state of the socket when the attempt timed out, or None if it
    could not be read.
    The attempt holds the connection.
    So the id that relaxations records the connection by stays unique while the
    attempt is kept.
    """

    connection: object
    sent: float | None
    at: float
    in_refresh: bool = False
    tcp: TcpInfo | None = None

    @property
    def network_loss(self) -> bool:
        """Whether the socket shows that the attempt was lost on the network; see
        TcpInfo.network_loss."""
        return self.tcp is not None and self.tcp.network_loss


@dataclass
class CommandAttempts:
    """The attempts of one command, while tracking_attempts tracks them."""

    # id of a connection -> when the command was last sent on it
    sent: dict[int, float] = field(default_factory=dict)
    timed_out: list[TimedOutAttempt] = field(default_factory=list)
    # How many handshakes AuthOutage rejected for the command, outside topology
    # refreshes
    auth_rejections: int = 0


@dataclass(frozen=True)
class Relaxation:
    """One relax of the timeout of a connection.

    at is when the client relaxed the connection.
    timeout is the relaxed timeout, or None if the connection blocks without one.
    """

    at: float
    timeout: float | None


# The attempts of the command the current thread or task runs. None outside
# tracking_attempts.
command_attempts: ContextVar[CommandAttempts | None] = ContextVar(
    "command_attempts", default=None
)
# id of a connection -> every relax of the connection's timeout, for every client of
# the process.
# A maintenance start notification relaxes the connection that got it.
# A MOVING relaxes every connection of the pool.
# relaxed_connections keeps the connections, so their ids stay unique.
# instrument_notifications() resets both.
relaxations: dict[int, list[Relaxation]] = defaultdict(list)
relaxed_connections: dict[int, object] = {}


@contextmanager
def tracking_attempts() -> Iterator[CommandAttempts]:
    """Track the attempts of the command the current thread or task runs."""
    attempts = CommandAttempts()
    token = command_attempts.set(attempts)
    try:
        yield attempts
    finally:
        command_attempts.reset(token)


def record_sent(connection):
    """Record that the current command is sent on connection."""
    attempts = command_attempts.get()
    if attempts is not None:
        attempts.sent[id(connection)] = _now()


def record_timed_out(connection):
    """Record that the current command timed out on connection, with the TCP
    state of its socket."""
    at = _now()
    address = f"{connection.host}:{connection.port}"
    tcp = _timed_out_socket_state(connection)
    record("timed_out", address)
    logging.info(f"Timeout on {address}: {tcp or 'TCP: unknown'}")
    attempts = command_attempts.get()
    if attempts is not None:
        attempts.timed_out.append(
            TimedOutAttempt(
                connection,
                attempts.sent.get(id(connection)),
                at,
                in_refresh.get(),
                tcp,
            )
        )


def record_relaxed(connection, timeout: float | None):
    """Record that the client relaxed the timeout of connection to timeout."""
    relaxed_connections[id(connection)] = connection
    relaxations[id(connection)].append(Relaxation(_now(), timeout))


def instrument(monkeypatch):
    """Install the hooks that feed the monitors; see ClientMonitor."""
    unattributed_events.clear()
    original_connect = Connection._connect
    original_connect_check_health = AbstractConnection.connect_check_health
    original_initialize = NodesManager.initialize
    original_move_slot = NodesManager.move_slot
    original_disconnect = AbstractConnection.disconnect
    original_wrap_socket_with_ssl = SSLConnection._wrap_socket_with_ssl
    original_send_packed_command = AbstractConnection.send_packed_command
    original_read_response = AbstractConnection.read_response
    original_mark_for_reconnect = AbstractConnection.mark_for_reconnect

    def _connect(self):
        address = f"{self.host}:{self.port}"
        record("dial", address)
        try:
            sock = original_connect(self)
        except BaseException as e:
            record("dial_failure", address, e)
            raise
        # SSLConnection._connect wraps the socket after this, so the TLS handshake
        # has not run yet.
        record_handshake(sock)
        return sock

    def connect_check_health(self, *args, **kwargs):
        try:
            return original_connect_check_health(self, *args, **kwargs)
        except BaseException as e:
            record("connect_failure", f"{self.host}:{self.port}", e)
            raise

    def disconnect(self, *args, **kwargs):
        if self._sock is not None:
            record_socket_state(self)
            record("drop", f"{self.host}:{self.port}")
        return original_disconnect(self, *args, **kwargs)

    def _wrap_socket_with_ssl(self, sock):
        # SSLConnection._connect dials through Connection._connect and then runs
        # the TLS handshake here. A failed handshake closes the socket before the
        # connection holds it, so it is a failed dial too.
        try:
            return original_wrap_socket_with_ssl(self, sock)
        except BaseException as e:
            record("dial_failure", f"{self.host}:{self.port}", e)
            raise

    def initialize(self, *args, **kwargs):
        record("refresh")
        try:
            with refreshing():
                return original_initialize(self, *args, **kwargs)
        except BaseException as e:
            record("refresh_failure", error=e)
            raise

    def move_slot(self, e):
        # The command went to the slot's owner in the slot map, so that node sent
        # the MOVED. move_slot also patches the slot after an ASK.
        if isinstance(e, MovedError):
            owners = self.slots_cache.get(e.slot_id)
            record("moved", owners[0].name if owners else None)
        return original_move_slot(self, e)

    def send_packed_command(self, command, check_health=True):
        record_sent(self)
        try:
            return original_send_packed_command(self, command, check_health)
        except TimeoutError:
            record_timed_out(self)
            raise

    def read_response(self, *args, **kwargs):
        try:
            return original_read_response(self, *args, **kwargs)
        except TimeoutError:
            record_timed_out(self)
            raise

    def mark_for_reconnect(self):
        # A closed connection connects on its next use anyway, and a marked one
        # reconnects once however often it is marked
        if self._sock is not None and not self.should_reconnect():
            record("marked", f"{self.host}:{self.port}")
        return original_mark_for_reconnect(self)

    monkeypatch.setattr(Connection, "_connect", _connect)
    monkeypatch.setattr(SSLConnection, "_wrap_socket_with_ssl", _wrap_socket_with_ssl)
    monkeypatch.setattr(
        AbstractConnection, "connect_check_health", connect_check_health
    )
    monkeypatch.setattr(AbstractConnection, "disconnect", disconnect)
    monkeypatch.setattr(NodesManager, "initialize", initialize)
    monkeypatch.setattr(NodesManager, "move_slot", move_slot)
    monkeypatch.setattr(AbstractConnection, "send_packed_command", send_packed_command)
    monkeypatch.setattr(AbstractConnection, "read_response", read_response)
    monkeypatch.setattr(AbstractConnection, "mark_for_reconnect", mark_for_reconnect)


def instrument_notifications(monkeypatch):
    """Install the hooks of the scenarios with maintenance notifications on.

    Call instrument() too: these hooks only add to it.
    It records the sends and the timeouts of every command.
    These hooks record when the client relaxes the timeout of a connection
    (set_tmp_settings with a relaxed timeout), into relaxations.

    A timer the client schedules (MaintNotificationsPoolHandler._schedule) runs
    bound to the monitor of the thread that scheduled it.
    So the reconnects that a MOVING schedules are counted for its client.
    """
    relaxations.clear()
    relaxed_connections.clear()
    original_set_tmp_settings = MaintNotificationsAbstractConnection.set_tmp_settings
    original_schedule = MaintNotificationsPoolHandler._schedule

    def set_tmp_settings(self, tmp_host_address=SENTINEL, tmp_relaxed_timeout=-1):
        if tmp_relaxed_timeout != -1:
            record_relaxed(self, tmp_relaxed_timeout)
        return original_set_tmp_settings(self, tmp_host_address, tmp_relaxed_timeout)

    def _schedule(self, delay, callback, *args):
        monitor = current_monitor.get()
        if monitor is None:
            return original_schedule(self, delay, callback, *args)

        def bound_callback(*callback_args):
            with bound_to(monitor):
                return callback(*callback_args)

        return original_schedule(self, delay, bound_callback, *args)

    monkeypatch.setattr(
        MaintNotificationsAbstractConnection, "set_tmp_settings", set_tmp_settings
    )
    monkeypatch.setattr(MaintNotificationsPoolHandler, "_schedule", _schedule)


def process_sockets_to(port: int) -> int | None:
    """Established TCP sockets of this process to the database port.

    Counts what the operating system sees, so it also finds sockets that left the
    client's pools without being closed. None when psutil is not installed.
    """
    if psutil is None:
        return None
    process = psutil.Process()
    # psutil 6 renamed Process.connections to net_connections.
    if hasattr(process, "net_connections"):
        connections = process.net_connections("tcp")
    else:
        connections = process.connections("tcp")
    return sum(
        1
        for c in connections
        if c.raddr and c.raddr.port == port and c.status == psutil.CONN_ESTABLISHED
    )


# Client-side faults the scenarios inject.


def _handshake_caller() -> str:
    """Where the handshake that runs now came from: the workload call that made
    it, and the redis-py functions in between, outermost first."""
    frames = traceback.extract_stack()[:-2]
    library = [
        f
        for f in frames
        if f"{os.sep}redis{os.sep}" in f.filename and f.name != "wrapper"
    ]
    if not library:
        return "outside redis-py"
    first = frames.index(library[0])
    workload = next(
        (f for f in reversed(frames[:first]) if "workloads" in f.filename), None
    )
    chain: list[str] = []
    for f in library:
        module = os.path.splitext(os.path.basename(f.filename))[0]
        name = f"{module}.{f.name}"
        if not chain or chain[-1] != name:
            chain.append(name)
        if module == "connection":
            # From here on every handshake runs the same connect path
            break
    origin = f"{workload.name}:{workload.lineno}" if workload else "no workload"
    return f"{origin} > " + " > ".join(chain)


class AuthOutage:
    """Rejects AUTH on one node for a while, to simulate a faulty server and
    validate that the library behaves reasonably against it.

    Nothing is rejected until arm() names the node. The outage then starts for
    each client with its first handshake to that node, and lasts
    AUTH_OUTAGE_SECONDS: the node accepts connections again, but not the
    database's credentials yet. The TCP connect succeeds and the handshake raises
    AuthenticationError, and the client reacts as it would to a real rejection: it
    keeps the socket and runs the handshake on it again on its next use. A client is
    the monitor current_monitor names. Each client gets the whole outage, as the
    clients start to route to the returning node at different times.
    """

    def __init__(self, duration: float = AUTH_OUTAGE_SECONDS):
        self.duration = duration
        self.node: str | None = None
        # monitor -> when the outage started for its client, how many handshakes
        # it rejected, and where they came from (see _handshake_caller)
        self._started: dict[ClientMonitor | None, float] = {}
        self._rejections: dict[ClientMonitor | None, int] = defaultdict(int)
        self._callers: dict[ClientMonitor | None, Counter] = defaultdict(Counter)
        self._lock = threading.Lock()

    def arm(self, node: str):
        self.node = node

    def started(self, monitor: ClientMonitor | None) -> float | None:
        return self._started.get(monitor)

    def ended(self, monitor: ClientMonitor | None) -> float | None:
        started = self._started.get(monitor)
        return None if started is None else started + self.duration

    def over(self, monitor: ClientMonitor | None) -> bool:
        ended = self.ended(monitor)
        return ended is not None and _now() >= ended

    def rejections(self, monitor: ClientMonitor | None) -> int:
        return self._rejections[monitor]

    def callers(self, monitor: ClientMonitor | None) -> dict[str, int]:
        """Where the client's rejected handshakes came from, most common first."""
        return dict(self._callers[monitor].most_common())

    def rejects(self, address: str) -> bool:
        if address != self.node:
            return False
        monitor = current_monitor.get()
        now = _now()
        with self._lock:
            started = self._started.get(monitor)
            if started is None:
                started = self._started[monitor] = now
                first = True
            else:
                first = False
        if first:
            name = monitor.name if monitor is not None else "an unbound client"
            logging.info(f"AUTH outage on {address} for {self.duration}s for {name}")
        if now - started >= self.duration:
            return False
        caller = _handshake_caller()
        with self._lock:
            self._rejections[monitor] += 1
            self._callers[monitor][caller] += 1
        # The app command whose handshake this is, so validate_auth_outage can tell
        # the handshakes the app's commands made from the ones the client makes
        # on its own
        attempts = command_attempts.get()
        if attempts is not None and not in_refresh.get():
            attempts.auth_rejections += 1
        return True

    def expected_dial(self, event: _Event) -> bool:
        """Whether the monitor's event is a dial to the node while it rejects AUTH
        for the client that current_monitor names.

        The client keeps the socket of a rejected handshake, so it dials the node
        only for a new connection. validate_auth_outage bounds the handshakes by the
        failed commands instead of by a rate.
        """
        started = self.started(current_monitor.get())
        return (
            started is not None
            and event.kind == "dial"
            and event.address == self.node
            and started <= event.at <= started + self.duration
        )

    def expected(self, error: "CommandError") -> bool:
        """Whether the app's error is one the outage causes, for the client that
        current_monitor names."""
        return self.expected_for(current_monitor.get(), error)

    def expected_for(
        self, monitor: ClientMonitor | None, error: "CommandError"
    ) -> bool:
        """Whether the app's error is one the outage causes, for monitor's client."""
        started = self.started(monitor)
        return (
            started is not None
            and error.error_type == AuthenticationError.__name__
            and started <= error.at <= started + self.duration + TRANSITION_MARGIN
        )


def inject_auth_outage(monkeypatch, outage: AuthOutage):
    original_handshake = AbstractConnection.on_connect_check_health

    def on_connect_check_health(self, *args, **kwargs):
        if outage.rejects(f"{self.host}:{self.port}"):
            # A real handshake connects the parser before it sends HELLO, so
            # a rejected one leaves a connected parser on the kept socket.
            self._parser.on_connect(self)
            raise AuthenticationError(AUTH_REJECTED_MESSAGE)
        return original_handshake(self, *args, **kwargs)

    monkeypatch.setattr(
        AbstractConnection, "on_connect_check_health", on_connect_check_health
    )


# What the client holds: its topology and its connections.
# A standalone client has one endpoint, which serves every key.
# The helpers below treat it as the client's only primary.


def _endpoint(client: Redis | AsyncRedis) -> str:
    """The "host:port" of a standalone client's endpoint.

    It is the same address that the client's connections and the instrument()
    hooks record.
    With maintenance notifications on, a MOVING points the pool to the new node for
    a while.
    The endpoint stays the configured one, which the pool keeps as
    orig_host_address.
    """
    kwargs = client.connection_pool.connection_kwargs
    host = kwargs.get("orig_host_address") or kwargs["host"]
    return f"{host}:{kwargs['port']}"


def _primaries(
    client: Redis | AsyncRedis | RedisCluster | AsyncRedisCluster,
) -> set[str]:
    if isinstance(client, (Redis, AsyncRedis)):
        return {_endpoint(client)}
    return {node.name for node in client.get_primaries()}


def _slot_owners(client: RedisCluster | AsyncRedisCluster) -> set[str]:
    return {
        nodes[0].name for nodes in client.nodes_manager.slots_cache.values() if nodes
    }


def _slot_map(client: RedisCluster | AsyncRedisCluster) -> dict[int, str]:
    """slot -> the name of the node that owns it, in the client's slot map."""
    return {
        slot: nodes[0].name
        for slot, nodes in list(client.nodes_manager.slots_cache.items())
        if nodes
    }


def _mapped_slots(client: RedisCluster | AsyncRedisCluster) -> int:
    return sum(1 for nodes in client.nodes_manager.slots_cache.values() if nodes)


def _connections_of(pool) -> list:
    with pool._lock:
        return [*pool._get_free_connections(), *pool._get_in_use_connections()]


def _pool_connections(node) -> list:
    if node.redis_connection is None:
        return []
    return _connections_of(node.redis_connection.connection_pool)


def _client_connections(client: Redis | RedisCluster) -> list:
    """Every connection the client's pools hold.

    A standalone client has one pool.
    A cluster client has a pool per node and per startup node.
    """
    if isinstance(client, Redis):
        return _connections_of(client.connection_pool)
    # A startup node is often the same object as a node of the topology.
    nodes = {
        id(node): node
        for node in [
            *client.nodes_manager.nodes_cache.values(),
            *client.nodes_manager.startup_nodes.values(),
        ]
    }
    return [conn for node in nodes.values() for conn in _pool_connections(node)]


def _open_sockets(client: Redis | RedisCluster) -> int:
    return sum(1 for conn in _client_connections(client) if conn._sock is not None)


def _connections_to(client: Redis | RedisCluster, address: str) -> int:
    """The connected sockets the client holds to address. A connection whose
    connect failed stays in the pool, disconnected, so it is not counted."""
    if isinstance(client, Redis):
        return _open_sockets(client) if address == _endpoint(client) else 0
    node = client.get_node(node_name=address)
    if node is None:
        return 0
    return sum(1 for conn in _pool_connections(node) if conn._sock is not None)


def _peer(conn) -> tuple[str, bool] | None:
    """The IP the connection is connected to, and whether the server closed its
    side, or None if it is not connected."""
    sock = conn._sock
    if sock is None:
        return None
    try:
        ip = sock.getpeername()[0]
    except OSError:
        # Another thread closed the socket meanwhile.
        return None
    tcp = sock_tcp_info(sock)
    return ip, tcp is not None and tcp.server_closed


def _peers(connections: list) -> tuple[dict[str, int], dict[str, int]]:
    """Count the connections by the IP they are connected to.

    Returns the sockets the server still serves, then the ones it closed (see
    ClientSnapshot.closed_peers).
    """
    served: Counter[str] = Counter()
    closed: Counter[str] = Counter()
    for peer in map(_peer, connections):
        if peer is not None:
            (closed if peer[1] else served)[peer[0]] += 1
    return dict(served), dict(closed)


def _standalone_snapshot(client: Redis) -> ClientSnapshot:
    connections = _client_connections(client)
    endpoint = _endpoint(client)
    connected = sum(1 for conn in connections if conn._sock is not None)
    served, closed = _peers(connections)
    return ClientSnapshot(
        _now(),
        frozenset({endpoint}),
        {endpoint: len(connections)},
        {endpoint: connected},
        connected,
        0,
        served,
        closed,
    )


def _snapshot(client: Redis | RedisCluster) -> ClientSnapshot:
    if isinstance(client, Redis):
        return _standalone_snapshot(client)
    pools = {
        name: _pool_connections(node)
        for name, node in list(client.nodes_manager.nodes_cache.items())
    }
    return ClientSnapshot(
        _now(),
        frozenset(_primaries(client)),
        {name: len(conns) for name, conns in pools.items()},
        {
            name: sum(1 for conn in conns if conn._sock is not None)
            for name, conns in pools.items()
        },
        _open_sockets(client),
        _mapped_slots(client),
    )
