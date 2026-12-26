"""The async counterparts of the client monitor and the client-side fault hooks in
tests/test_scenario/scenario_monitor.py: the sampler is a task on the event loop,
and the instrumentation wraps the asyncio connection and nodes manager classes.
As in the sync suite, a standalone client's endpoint is its only primary.
"""

import asyncio
from collections import Counter
from typing import Callable

from redis.asyncio import Redis, RedisCluster
from redis.asyncio.cluster import NodesManager
from redis.asyncio.connection import (
    AbstractConnection,
    AsyncMaintNotificationsAbstractConnection,
    Connection,
)
from redis.exceptions import AuthenticationError, MovedError, TimeoutError
from redis.utils import SENTINEL
from tests.test_scenario.scenario_monitor import (
    AUTH_REJECTED_MESSAGE,
    MONITOR_INTERVAL_SECONDS,
    AuthOutage,
    ClientMonitor,
    ClientSnapshot,
    _endpoint,
    _mapped_slots,
    _now,
    _primaries,
    _socket_of,
    record,
    record_handshake,
    record_relaxed,
    record_sent,
    record_socket_state,
    record_timed_out,
    refreshing,
    relaxations,
    relaxed_connections,
    sock_tcp_info,
    unattributed_events,
)


class AsyncClientMonitor(ClientMonitor):
    """The async counterpart of ClientMonitor: the sampler is a task."""

    def __init__(
        self,
        snapshot: Callable[[], ClientSnapshot],
        name: str = "",
        request_rtts: Callable[[], dict[str, list[float]]] | None = None,
    ):
        super().__init__(snapshot, name, request_rtts)
        self._task: asyncio.Task | None = None

    def start(self):
        self.observe()
        self._task = asyncio.create_task(self._sample(), name="client_monitor")

    async def _sample(self):
        while not self._stop.is_set():
            await asyncio.sleep(MONITOR_INTERVAL_SECONDS)
            self.observe()

    async def stop(self):
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None


def instrument(monkeypatch):
    """Install the hooks that feed the monitors; see ClientMonitor."""
    unattributed_events.clear()
    original_connect = Connection._connect
    original_connect_check_health = AbstractConnection.connect_check_health
    original_initialize = NodesManager.initialize
    original_move_slot = NodesManager.move_slot
    original_disconnect = AbstractConnection.disconnect
    original_send_packed_command = AbstractConnection.send_packed_command
    original_read_response = AbstractConnection.read_response
    original_mark_for_reconnect = AbstractConnection.mark_for_reconnect

    async def _connect(self):
        address = f"{self.host}:{self.port}"
        record("dial", address)
        try:
            result = await original_connect(self)
        except BaseException as e:
            record("dial_failure", address, e)
            raise
        record_handshake(_socket_of(self))
        return result

    async def connect_check_health(self, *args, **kwargs):
        try:
            return await original_connect_check_health(self, *args, **kwargs)
        except BaseException as e:
            record("connect_failure", f"{self.host}:{self.port}", e)
            raise

    async def disconnect(self, *args, **kwargs):
        if self.is_connected:
            record_socket_state(self)
            record("drop", f"{self.host}:{self.port}")
        return await original_disconnect(self, *args, **kwargs)

    async def initialize(self, *args, **kwargs):
        record("refresh")
        try:
            with refreshing():
                return await original_initialize(self, *args, **kwargs)
        except BaseException as e:
            record("refresh_failure", error=e)
            raise

    async def move_slot(self, e):
        # The command went to the slot's owner in the slot map, so that node sent
        # the MOVED. move_slot also patches the slot after an ASK.
        if isinstance(e, MovedError):
            owners = self.slots_cache.get(e.slot_id)
            record("moved", owners[0].name if owners else None)
        return await original_move_slot(self, e)

    async def send_packed_command(self, command, check_health=True):
        record_sent(self)
        try:
            return await original_send_packed_command(self, command, check_health)
        except TimeoutError:
            record_timed_out(self)
            raise

    async def read_response(self, *args, **kwargs):
        try:
            return await original_read_response(self, *args, **kwargs)
        except TimeoutError:
            record_timed_out(self)
            raise

    def mark_for_reconnect(self):
        # A closed connection connects on its next use anyway, and a marked one
        # reconnects once however often it is marked
        if self.is_connected and not self.should_reconnect():
            record("marked", f"{self.host}:{self.port}")
        return original_mark_for_reconnect(self)

    monkeypatch.setattr(Connection, "_connect", _connect)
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
    """The async counterpart of instrument_notifications in the sync suite.

    The pool handler schedules its deferred work as tasks, which inherit the
    monitor binding of the task that scheduled them, so no hook is needed for it.
    """
    relaxations.clear()
    relaxed_connections.clear()
    original_set_tmp_settings = (
        AsyncMaintNotificationsAbstractConnection.set_tmp_settings
    )

    def set_tmp_settings(self, tmp_host_address=SENTINEL, tmp_relaxed_timeout=-1):
        if tmp_relaxed_timeout != -1:
            record_relaxed(self, tmp_relaxed_timeout)
        return original_set_tmp_settings(self, tmp_host_address, tmp_relaxed_timeout)

    monkeypatch.setattr(
        AsyncMaintNotificationsAbstractConnection, "set_tmp_settings", set_tmp_settings
    )


def inject_auth_outage(monkeypatch, outage: AuthOutage):
    original_handshake = AbstractConnection.on_connect_check_health

    async def on_connect_check_health(self, *args, **kwargs):
        if outage.rejects(f"{self.host}:{self.port}"):
            # A real handshake connects the parser before it sends HELLO, so
            # a rejected one leaves a connected parser on the kept socket.
            self._parser.on_connect(self)
            raise AuthenticationError(AUTH_REJECTED_MESSAGE)
        return await original_handshake(self, *args, **kwargs)

    monkeypatch.setattr(
        AbstractConnection, "on_connect_check_health", on_connect_check_health
    )


def _client_connections(client: Redis | RedisCluster) -> list:
    """Every connection the client holds.

    A standalone client has one pool.
    A cluster client has the connections of every node and startup node.
    """
    if isinstance(client, Redis):
        # No await, so no other task changes the pool meanwhile.
        pool = client.connection_pool
        return [*pool._get_free_connections(), *pool._get_in_use_connections()]
    # A startup node is often the same object as a node of the topology.
    nodes = {
        id(node): node
        for node in [
            *client.nodes_manager.nodes_cache.values(),
            *client.nodes_manager.startup_nodes.values(),
        ]
    }
    return [conn for node in nodes.values() for conn in node._connections]


def _open_sockets(client: Redis | RedisCluster) -> int:
    return sum(1 for conn in _client_connections(client) if conn.is_connected)


def _connections_to(client: Redis | RedisCluster, address: str) -> int:
    """The connected sockets the client holds to address.

    A connection whose connect failed stays with its node, disconnected.
    In a standalone client, it stays in the pool.
    Such a connection is not counted.
    """
    if isinstance(client, Redis):
        return _open_sockets(client) if address == _endpoint(client) else 0
    node = client.get_node(node_name=address)
    if node is None:
        return 0
    return sum(1 for conn in node._connections if conn.is_connected)


def _peers(connections: list) -> tuple[dict[str, int], dict[str, int]]:
    """Count the connections by the IP they are connected to.

    Returns the sockets the server still serves, then the ones it closed (see
    ClientSnapshot.closed_peers).
    """
    served: Counter[str] = Counter()
    closed: Counter[str] = Counter()
    for conn in connections:
        peer = conn.getpeername()
        if not peer:
            continue
        tcp = sock_tcp_info(_socket_of(conn))
        (closed if tcp is not None and tcp.server_closed else served)[peer] += 1
    return dict(served), dict(closed)


def _connected_peers(client: Redis) -> frozenset[str]:
    """The IPs the standalone client is connected to, through sockets the server
    still serves."""
    return frozenset(_snapshot(client).peers)


def _closed_peers(client: Redis) -> dict[str, int]:
    """The sockets the server closed that the standalone client still holds, by
    IP."""
    return _snapshot(client).closed_peers


def _standalone_snapshot(client: Redis) -> ClientSnapshot:
    connections = _client_connections(client)
    endpoint = _endpoint(client)
    connected = sum(1 for conn in connections if conn.is_connected)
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
    nodes = list(client.nodes_manager.nodes_cache.items())
    return ClientSnapshot(
        _now(),
        frozenset(_primaries(client)),
        {name: len(node._connections) for name, node in nodes},
        {
            name: sum(1 for conn in node._connections if conn.is_connected)
            for name, node in nodes
        },
        _open_sockets(client),
        _mapped_slots(client),
    )
