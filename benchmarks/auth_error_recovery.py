"""
Benchmark for recovering from authentication errors (sync client).

After an authentication error, a connection can either drop its socket and
open a new one, or keep the socket and run the handshake again on it. This
benchmark measures the cost of that recovery, and checks that the normal
command path has no extra cost.

Scenarios (``--scenario``):

- ``handshake``: a credential provider returns wrong credentials
  ``--failures`` times, then the right ones. It reports the time to the first
  successful command and the number of sockets opened.
- ``noauth-drain``: a pipeline with ``RESET`` first and ``--batch-sizes``
  GETs after it. ``RESET`` makes the connection the default user again. The
  scenario requires a password for the default user while it runs, so every
  GET after the ``RESET`` gets a NOAUTH error. It reports the time for the
  failed pipeline plus the next command, which recovers the connection.
- ``hotpath``: single GETs and pipelines of GETs on an authenticated
  connection, to check that the normal command path costs the same.
- ``all``: every scenario above.

The ``noauth-drain`` scenario changes the default user for its duration, so
run it against a disposable server only. It restores the default user when
it ends.

To compare a change with its baseline, run the same command once with each
checkout first on ``PYTHONPATH``, and compare the reports:

    PYTHONPATH=. python benchmarks/auth_error_recovery.py --scenario all
    PYTHONPATH=../redis-py-bench-master \\
        python benchmarks/auth_error_recovery.py --scenario all

Pass ``--delay-ms`` to add an artificial delay per round trip, as in
``connection_handshake.py``. Without it, localhost hides the cost of a round
trip. Pass ``--ssl`` to include the TLS handshake in a new connection.

Assumes a Redis server at --host/--port (defaults to localhost:6379), and
admin credentials (--username/--password, if needed) that can run ACL
commands. Not part of the CI test matrix.
"""

import argparse
import statistics
import time

import redis
from benchmarks.connection_handshake import _LatencySocket, _percentile
from redis.backoff import NoBackoff
from redis.credentials import CredentialProvider
from redis.retry import Retry
from redis.utils import str_if_bytes

BENCH_USER = "bench_auth_error_recovery"
BENCH_PASSWORD = "bench-secret"
DEFAULT_USER_PASSWORD = "bench-default-secret"
KEY = "bench_auth_error_recovery:key"


class _ConnectCounter:
    """Counts the sockets the benchmark connections open."""

    count = 0


def _connection_class(args):
    base = redis.SSLConnection if args.ssl else redis.Connection
    latency_seconds = args.delay_ms / 1000.0

    class BenchConnection(base):
        def _connect(self):
            _ConnectCounter.count += 1
            sock = super()._connect()
            if latency_seconds > 0:
                sock = _LatencySocket(sock, latency_seconds)
            return sock

    return BenchConnection


class _FlakyCredentialProvider(CredentialProvider):
    """Returns wrong credentials ``failures`` times, then the right ones."""

    def __init__(self, failures):
        self._failures = failures
        self._calls = 0

    def get_credentials(self):
        self._calls += 1
        if self._calls <= self._failures:
            return BENCH_USER, "wrong"
        return BENCH_USER, BENCH_PASSWORD


def _bench_client(args, **kwargs):
    """A client whose connections are counted and see ``--delay-ms``."""
    kwargs.update(host=args.host, port=args.port, protocol=args.protocol)
    if args.ssl:
        kwargs.update(
            ssl_ca_certs=args.ssl_ca_certs,
            ssl_certfile=args.ssl_certfile,
            ssl_keyfile=args.ssl_keyfile,
            ssl_cert_reqs=args.ssl_cert_reqs,
        )
    pool = redis.ConnectionPool(connection_class=_connection_class(args), **kwargs)
    return redis.Redis.from_pool(pool)


def _admin_client(args):
    kwargs = dict(host=args.host, port=args.port)
    if args.username:
        kwargs["username"] = args.username
    if args.password:
        kwargs["password"] = args.password
    if args.ssl:
        kwargs.update(
            ssl=True,
            ssl_ca_certs=args.ssl_ca_certs,
            ssl_certfile=args.ssl_certfile,
            ssl_keyfile=args.ssl_keyfile,
            ssl_cert_reqs=args.ssl_cert_reqs,
        )
    return redis.Redis(**kwargs)


def _report(title, latencies_ms, connects):
    latencies_ms = sorted(latencies_ms)
    print(f"  {title}")
    print(
        f"    mean {statistics.fmean(latencies_ms):.3f} ms"
        f" | p50 {_percentile(latencies_ms, 50):.3f} ms"
        f" | p99 {_percentile(latencies_ms, 99):.3f} ms"
        f" | sockets opened per run {connects / len(latencies_ms):.2f}"
    )


def run_handshake(args):
    print(f"Scenario handshake: {args.failures} rejected handshake(s), then success")
    latencies_ms = []
    _ConnectCounter.count = 0
    for _ in range(args.n):
        client = _bench_client(
            args,
            credential_provider=_FlakyCredentialProvider(args.failures),
            retry=Retry(NoBackoff(), args.failures),
        )
        try:
            start = time.perf_counter()
            client.ping()
            latencies_ms.append((time.perf_counter() - start) * 1000.0)
        finally:
            client.close()
    _report("time to the first successful command", latencies_ms, _ConnectCounter.count)


def _require_default_user_password(admin):
    """Make the default user require a password. Returns the restore rules."""
    rules = None
    for line in admin.acl_list():
        line = str_if_bytes(line)
        if line.startswith("user default "):
            rules = line[len("user default ") :].split()
    if rules is None:
        raise SystemExit("Cannot read the default user's rules from ACL LIST.")
    admin.execute_command(
        "ACL", "SETUSER", "default", "resetpass", f">{DEFAULT_USER_PASSWORD}"
    )
    return rules


def run_noauth_drain(args, admin):
    print("Scenario noauth-drain: RESET, then a batch of GETs that get NOAUTH")
    rules = _require_default_user_password(admin)
    try:
        for size in args.batch_sizes:
            latencies_ms = []
            _ConnectCounter.count = 0
            client = _bench_client(
                args,
                username=BENCH_USER,
                password=BENCH_PASSWORD,
                retry=Retry(NoBackoff(), 0),
            )
            try:
                client.ping()
                for _ in range(args.n):
                    pipe = client.pipeline(transaction=False)
                    pipe.execute_command("RESET")
                    for _ in range(size):
                        pipe.get(KEY)
                    start = time.perf_counter()
                    try:
                        pipe.execute()
                    except redis.AuthenticationError:
                        pass
                    else:
                        raise SystemExit("The pipeline did not get a NOAUTH error.")
                    # Recovers the connection: a new handshake or a new socket
                    client.ping()
                    latencies_ms.append((time.perf_counter() - start) * 1000.0)
            finally:
                client.close()
            # The first socket comes from the warm-up PING, not from a run
            _report(
                f"batch of {size} GETs: failed pipeline + recovering command",
                latencies_ms,
                _ConnectCounter.count - 1,
            )
    finally:
        admin.execute_command("ACL", "SETUSER", "default", "reset", *rules)


def run_hotpath(args):
    print(f"Scenario hotpath: {args.ops} GETs, then pipelines of 100 GETs")
    client = _bench_client(args, username=BENCH_USER, password=BENCH_PASSWORD)
    try:
        client.set(KEY, "value")
        _ConnectCounter.count = 0
        latencies_ms = []
        for _ in range(args.ops):
            start = time.perf_counter()
            client.get(KEY)
            latencies_ms.append((time.perf_counter() - start) * 1000.0)
        _report("single GET", latencies_ms, _ConnectCounter.count)

        latencies_ms = []
        for _ in range(max(1, args.ops // 100)):
            pipe = client.pipeline(transaction=False)
            for _ in range(100):
                pipe.get(KEY)
            start = time.perf_counter()
            pipe.execute()
            latencies_ms.append((time.perf_counter() - start) * 1000.0)
        _report("pipeline of 100 GETs", latencies_ms, _ConnectCounter.count)
    finally:
        client.delete(KEY)
        client.close()


def run(args):
    print(f"redis-py under test: {redis.__file__}")
    print(
        f"  host={args.host}:{args.port} protocol={args.protocol} ssl={args.ssl} "
        f"delay_ms={args.delay_ms} n={args.n}"
    )
    admin = _admin_client(args)
    admin.acl_setuser(
        BENCH_USER,
        enabled=True,
        passwords=[f"+{BENCH_PASSWORD}"],
        commands=["+@all"],
        keys=["*"],
    )
    try:
        if args.scenario in ("handshake", "all"):
            run_handshake(args)
        if args.scenario in ("noauth-drain", "all"):
            run_noauth_drain(args, admin)
        if args.scenario in ("hotpath", "all"):
            run_hotpath(args)
    finally:
        admin.acl_deluser(BENCH_USER)
        admin.close()


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--scenario",
        choices=("handshake", "noauth-drain", "hotpath", "all"),
        default="all",
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--username", default=None, help="admin user for ACL setup")
    parser.add_argument("--password", default=None, help="admin password")
    parser.add_argument("--protocol", type=int, default=3, choices=(2, 3))
    parser.add_argument("--n", type=int, default=500, help="runs per measurement")
    parser.add_argument(
        "--failures",
        type=int,
        default=1,
        help="rejected handshakes before success (handshake scenario)",
    )
    parser.add_argument(
        "--batch-sizes",
        type=lambda value: [int(size) for size in value.split(",")],
        default=[10, 100, 1000, 10000],
        help="comma-separated GET counts after the RESET (noauth-drain scenario)",
    )
    parser.add_argument(
        "--ops", type=int, default=20000, help="GETs to time (hotpath scenario)"
    )
    parser.add_argument(
        "--delay-ms",
        type=float,
        default=0.0,
        help="artificial delay (ms) per round trip",
    )
    parser.add_argument("--ssl", action="store_true", help="connect with TLS")
    parser.add_argument("--ssl-ca-certs", default=None)
    parser.add_argument("--ssl-certfile", default=None)
    parser.add_argument("--ssl-keyfile", default=None)
    parser.add_argument("--ssl-cert-reqs", default="required")
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
