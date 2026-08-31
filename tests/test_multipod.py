"""Test suite: broker-mediated global stop (multi-pod island support).

The offline half drives BrokerStopSignal over a stubbed AMQP transport and
always runs. The broker half needs a real RabbitMQ on localhost:5672 and
skips with a message when there is none.

Offline (stub transport, always runs):
  MP-1  topology: run-scoped fanout exchange, own exclusive queue, bound,
        and purged at construction
  MP-2  set() publishes to the run's exchange and is idempotent
  MP-3  is_set() polls non-blocking and latches: no round trips after the
        first sighting
  MP-4  drop-in shape: a signal already carrying STOP halts IslandGA at
        generation 0, exactly as a pre-set mp.Event does

Broker-backed (needs RabbitMQ, skips cleanly):
  MP-5  fanout: one set() is observed by three separate instances on the
        same run id
  MP-6  isolation: a set() on run A is never observed by run B
  MP-7  staleness: a STOP from a torn-down run is not visible to a fresh
        signal built afterwards on the same run id
  MP-8  cross-process halt: island 0 publishes STOP on reaching its target
        and island 1, in another process, stops far short of its generation
        cap without ever reaching a target of its own
  MP-9  end-to-end: run_islands.py --quick --broker rabbitmq --stop broker
        completes, migrants flow, and no island stops early
"""

import sys
sys.path.insert(0, ".")

import json
import multiprocessing as mp
import os
import subprocess
import tempfile
import time
import types
from pathlib import Path

from statistics import pstdev

import config
from ga import (BitFlipMutation, EngineConfig, Termination,
                TournamentSelection, TwoPointCrossover)
from regenerate_summaries import build_summary
from services.fitness_client import InProcessFitnessClient
from services.island import IslandGA
from services.island_results import (aggregate_island_run,
                                     build_island_summary,
                                     partition_population)

failures: list[str] = []

#  Override when the broker is not on localhost, e.g. a container published on
#  the Windows host and reached from WSL:  RABBIT_HOST=172.x.x.x python ...
RABBIT_HOST = os.environ.get("RABBIT_HOST", "localhost")
CELL_N, CELL_P = 80, 60
PEAK_SEED, _ = config.derive_seeds(CELL_N, CELL_P, 0)


def check(name: str, ok: bool):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    if not ok:
        failures.append(name)


def _engine(max_generations: int, subpop: int = CELL_N,
            target: float = 1.0) -> EngineConfig:
    return EngineConfig(population_size=subpop, elitism=config.ELITE_SIZE,
                        selection=TournamentSelection(k=config.TOURNAMENT_K),
                        crossover=TwoPointCrossover(rate=config.CROSSOVER_RATE),
                        mutation=BitFlipMutation(),
                        termination=Termination(max_generations,
                                                target_fitness=target))


#  offline half: a stub AMQP transport that records what was asked of it
class _FakeMethod:
    def __init__(self, queue):
        self.queue = queue


class _FakeDeclareOk:
    def __init__(self, queue):
        self.method = _FakeMethod(queue)


class _FakeChannel:
    def __init__(self, log):
        self.log = log
        self.inbox: list[bytes] = []
        self._seq = 0

    def exchange_declare(self, **kw):
        self.log.append(("exchange_declare", kw))

    def queue_declare(self, queue="", **kw):
        self.log.append(("queue_declare", dict(queue=queue, **kw)))
        self._seq += 1
        return _FakeDeclareOk(f"amq.gen-stub{self._seq}")

    def queue_bind(self, **kw):
        self.log.append(("queue_bind", kw))

    def queue_purge(self, queue):
        self.log.append(("queue_purge", queue))
        self.inbox.clear()

    def basic_publish(self, exchange="", routing_key="", body=b""):
        self.log.append(("basic_publish", exchange, routing_key, body))

    def basic_get(self, queue, auto_ack=False):
        self.log.append(("basic_get", queue))
        if self.inbox:
            return _FakeMethod(queue), None, self.inbox.pop(0)
        return None, None, None


class _FakeConnection:
    def __init__(self, log):
        self.log = log
        self._ch = _FakeChannel(log)

    def channel(self):
        return self._ch

    def close(self):
        self.log.append(("connection_close",))


def _install_stub_pika():
    """Put a stub 'pika' in sys.modules so BrokerStopSignal's lazy import
    picks it up, and hand back the call log plus the live channel."""
    log: list = []
    conn = _FakeConnection(log)
    stub = types.ModuleType("pika")
    stub.ConnectionParameters = lambda host, **kw: {"host": host, **kw}
    stub.BlockingConnection = lambda params: conn
    sys.modules["pika"] = stub
    return log, conn._ch


def _uninstall_stub_pika():
    sys.modules.pop("pika", None)


_stub_log, _stub_ch = _install_stub_pika()
from services.migration import BrokerStopSignal  # noqa: E402  (needs the stub)

# MP-1
sig = BrokerStopSignal(RABBIT_HOST, "run-alpha")
kinds = [entry[0] for entry in _stub_log]


def _kwargs_of(kind):
    return next(entry[1] for entry in _stub_log if entry[0] == kind)


ex, qd, qb = (_kwargs_of("exchange_declare"), _kwargs_of("queue_declare"),
              _kwargs_of("queue_bind"))
purged = [e[1] for e in _stub_log if e[0] == "queue_purge"]
own_queue = "amq.gen-stub1"
ok = (ex["exchange"] == "stop-run-alpha"
      and ex["exchange_type"] == "fanout"
      and qd["queue"] == ""                      # server-named
      and qd.get("exclusive") is True            # private to this connection
      and qb["exchange"] == "stop-run-alpha"
      and qb["queue"] == own_queue
      and purged == [own_queue]                  # purged, and only its own
      and kinds.index("queue_purge") > kinds.index("queue_bind"))
check("MP-1 topology: run-scoped fanout exchange + own exclusive queue, purged",
      ok)

# MP-2
_stub_log.clear()
sig.set()
sig.set()                                        # idempotent: no error
publishes = [e for e in _stub_log if e[0] == "basic_publish"]
ok = (len(publishes) == 2
      and all(p[1] == "stop-run-alpha" for p in publishes)   # to the exchange,
      and all(p[2] == "" for p in publishes)                 # not a queue
      and sig.is_set())                          # latches for the publisher
check("MP-2 set() publishes to the run's fanout exchange, idempotent", ok)

# MP-3
_stub_log.clear()
observer = BrokerStopSignal(RABBIT_HOST, "run-alpha")
_stub_log.clear()
before = observer.is_set()                       # empty queue -> False
gets_after_miss = len([e for e in _stub_log if e[0] == "basic_get"])
_stub_ch.inbox.append(b"STOP")
seen = observer.is_set()                         # message present -> True
_stub_log.clear()
again = observer.is_set() and observer.is_set()
gets_after_latch = len([e for e in _stub_log if e[0] == "basic_get"])
ok = (before is False and gets_after_miss == 1   # polled, non-blocking
      and seen is True and again is True
      and gets_after_latch == 0)                 # latched, no more round trips
check("MP-3 is_set() polls non-blocking and latches after first sighting", ok)

# MP-4
stopped = BrokerStopSignal(RABBIT_HOST, "run-alpha")
_stub_ch.inbox.append(b"STOP")                   # STOP already waiting
result = IslandGA(InProcessFitnessClient(config.CHROMOSOME_LENGTH, CELL_P,
                                         PEAK_SEED),
                  _engine(50), optimum_event=stopped).run(
    run_index=0, peak_seed=PEAK_SEED,
    worker_seed=config.derive_island_worker_seed(CELL_N, CELL_P, 0, 0))
check("MP-4 drop-in: a signal carrying STOP halts IslandGA at 0 generations",
      result.generations_run == 0)

_uninstall_stub_pika()


#  aggregation equivalence: the shared aggregation vs a reference copy of the
#  original inline implementation, checked on fixed synthetic input.
def _reference_aggregate(islands, npop, peaks, island_count, run_index,
                         peak_seed, max_generations):
    islands = sorted(islands, key=lambda d: d["island"])   # done by the caller
    rows = [d["row"] for d in islands]
    best = max(r["final_best_fitness"] for r in rows)
    reached = [r for r in rows if r["optimum_reached"]]
    wall = max(d["loop_end"] for d in islands) - min(d["loop_start"] for d in islands)
    total_evals = sum(r["total_evaluations"] for r in rows)
    lat = [r["grpc_latency_mean_ms"] for r in rows
           if r["grpc_latency_mean_ms"] is not None]

    run_row = {
        "configuration": f"island-I{island_count}",
        "problem": rows[0]["problem"],
        "run_index": run_index,
        "peak_seed": peak_seed,
        "worker_seed": config.derive_island_worker_seed(npop, peaks,
                                                        run_index, 0),
        "population_size": npop,
        "chromosome_length": config.CHROMOSOME_LENGTH,
        "peak_count": peaks,
        "max_generations": max_generations,
        "island_count": island_count,
        "final_best_fitness": best,
        "optimum_reached": bool(reached),
        "generations_to_optimum": (
            min(r["generations_to_optimum"] for r in reached)
            if reached else None),
        "generations_run": max(r["generations_run"] for r in rows),
        "wall_time_s": wall,
        "total_evaluations": total_evals,
        "evaluation_throughput": total_evals / wall if wall > 0 else 0.0,
        "cpu_time_s": sum(r["cpu_time_s"] for r in rows),
        "peak_rss_mb": max(r["peak_rss_mb"] for r in rows),
        "cpu_utilisation_pct": None,
        "memory_mb_prometheus": None,
        "grpc_latency_mean_ms": (sum(lat) / len(lat)) if lat else None,
        "grpc_latency_max_ms": (
            max(r["grpc_latency_max_ms"] for r in rows
                if r["grpc_latency_max_ms"] is not None) if lat else None),
        "migration_overhead_total_s": sum(
            r["migration_overhead_total_s"] or 0.0 for r in rows),
        "migrants_sent": sum(d["sent"] for d in islands),
        "migrants_received": sum(d["received"] for d in islands),
    }
    per_island_convergence = {str(d["island"]): d["convergence"]
                              for d in islands}
    return run_row, per_island_convergence


def _synthetic(island, *, best, reached, gens_to_opt, gens, evals, cpu, rss,
               lat_mean, lat_max, overhead, sent, recv, t0, t1):
    return {
        "island": island, "loop_start": t0, "loop_end": t1,
        "sent": sent, "received": recv,
        "row": {"problem": "P-PEAKS(N=256,P=100)",
                "final_best_fitness": best, "optimum_reached": reached,
                "generations_to_optimum": gens_to_opt, "generations_run": gens,
                "total_evaluations": evals, "cpu_time_s": cpu,
                "peak_rss_mb": rss, "grpc_latency_mean_ms": lat_mean,
                "grpc_latency_max_ms": lat_max,
                "migration_overhead_total_s": overhead},
        "convergence": [{"generation": 0, "best_fitness": best,
                         "mean_fitness": best / 2, "evaluations": evals,
                         "elapsed_s": 0.5}],
    }


# Out-of-order islands, an unreached optimum on one, a null latency, and a
# null migration overhead; exercises every branch in the function.
_CASE_GRPC = [
    _synthetic(2, best=0.97, reached=False, gens_to_opt=None, gens=310,
               evals=41000, cpu=9.1, rss=190.0, lat_mean=0.44, lat_max=6.0,
               overhead=0.31, sent=75, recv=70, t0=1000.9, t1=1042.2),
    _synthetic(0, best=1.0, reached=True, gens_to_opt=288, gens=290,
               evals=39000, cpu=8.4, rss=205.5, lat_mean=0.41, lat_max=5.2,
               overhead=0.28, sent=75, recv=65, t0=1000.5, t1=1041.0),
    _synthetic(1, best=0.99, reached=True, gens_to_opt=301, gens=305,
               evals=40500, cpu=8.9, rss=198.0, lat_mean=None, lat_max=None,
               overhead=None, sent=75, recv=72, t0=1001.2, t1=1040.4),
]
# All-null latency: the monolith-style branch where grpc fields stay None.
_CASE_NOLAT = [
    _synthetic(0, best=0.88, reached=False, gens_to_opt=None, gens=500,
               evals=62500, cpu=15.0, rss=150.0, lat_mean=None, lat_max=None,
               overhead=0.5, sent=125, recv=120, t0=2000.0, t1=2100.0),
    _synthetic(1, best=0.91, reached=False, gens_to_opt=None, gens=500,
               evals=62500, cpu=15.5, rss=155.0, lat_mean=None, lat_max=None,
               overhead=0.6, sent=125, recv=118, t0=2000.3, t1=2101.5),
]

# MP-10
ok = True
for case, count in ((_CASE_GRPC, 3), (_CASE_NOLAT, 2)):
    want = _reference_aggregate(case, 500, 100, count, 7, 12345, 500)
    got = aggregate_island_run(case, 500, 100, count, 7, 12345, 500)
    if want != got:
        ok = False
        for k in want[0]:
            if want[0][k] != got[0][k]:
                print(f"        {k}: {want[0][k]!r} != {got[0][k]!r}")
check("MP-10 refactor is pure: extracted aggregation == original inline code",
      ok)

# MP-11
ok = all(partition_population(n, i)
         == [n // i + (1 if x < n % i else 0) for x in range(i)]
         for n, i in ((500, 4), (500, 3), (100, 8), (1000, 16), (80, 2), (7, 3)))
check("MP-11 population partition matches the original divmod split", ok)

# MP-12
_rows = [aggregate_island_run(_CASE_GRPC, 500, 100, 3, r, 12345, 500)[0]
         for r in (0, 1)]
_want = build_summary(_rows)
_want["island_count"] = 3
_want["migration_overhead_total_s"] = {
    "mean": sum(r["migration_overhead_total_s"] for r in _rows) / len(_rows),
    "std": 0.0 if len(_rows) < 2 else pstdev(
        [r["migration_overhead_total_s"] for r in _rows]),
}
check("MP-12 island summary matches the original inline summary block",
      build_island_summary(_rows, 3) == _want)


#  broker half
def _broker_available(host: str) -> tuple[bool, str]:
    try:
        import pika
    except ImportError:
        return False, "pika is not installed (pip install -r requirements-services.txt)"
    try:
        pika.BlockingConnection(pika.ConnectionParameters(
            host, socket_timeout=2.0, connection_attempts=1,
            retry_delay=0.0)).close()
        return True, ""
    except Exception as e:
        return False, f"no RabbitMQ at {host}:5672 ({type(e).__name__})"


def _wait_set(signal, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if signal.is_set():
            return True
        time.sleep(0.02)
    return False


def _stays_clear(signal, window: float = 1.0) -> bool:
    deadline = time.time() + window
    while time.time() < deadline:
        if signal.is_set():
            return False
        time.sleep(0.02)
    return True


def _halt_proc(idx, run_id, host, target, max_gen, barrier, out_q):
    """One island, no migration, stop signal over the broker. Only the island
    given a reachable target ever publishes; the other can stop early solely
    because the STOP crossed the process boundary."""
    from services.migration import BrokerStopSignal as BSS

    signal = BSS(host, run_id)
    ga = IslandGA(InProcessFitnessClient(config.CHROMOSOME_LENGTH, CELL_P,
                                         PEAK_SEED),
                  _engine(max_gen), optimum_event=signal)
    ga.fitness.optimum = target   # test-only instance override on the descriptor
    barrier.wait(timeout=30)      # both queues bound before either loop starts
    res = ga.run(run_index=0, peak_seed=PEAK_SEED,
                 worker_seed=config.derive_island_worker_seed(
                     CELL_N, CELL_P, 0, idx))
    out_q.put({"i": idx, "gens": res.generations_run,
               "best": res.final_best_fitness})
    signal.close()


if __name__ == "__main__":
    available, why = _broker_available(RABBIT_HOST)
    if not available:
        print(f"\n  [SKIP] MP-5..MP-9 broker checks: {why}")
        print("         start one with: "
              "docker run -d --name rabbitmq -p 5672:5672 rabbitmq:3-alpine")
        if failures:
            print(f"\nFAILED: {failures}")
            sys.exit(1)
        print("\nOFFLINE MULTIPOD CHECKS PASS (broker checks skipped)")
        sys.exit(0)

    from services.migration import BrokerStopSignal as BSS

    # MP-5
    rid = "test-fanout"
    observers = [BSS(RABBIT_HOST, rid) for _ in range(3)]
    publisher = BSS(RABBIT_HOST, rid)
    publisher.set()
    ok = all(_wait_set(o) for o in observers)
    check("MP-5 fanout: one set() observed by three separate instances", ok)
    for s in observers + [publisher]:
        s.close()

    # MP-6
    rid_a, rid_b = "test-iso-a", "test-iso-b"
    obs_a, obs_b = BSS(RABBIT_HOST, rid_a), BSS(RABBIT_HOST, rid_b)
    BSS(RABBIT_HOST, rid_a).set()
    saw_a = _wait_set(obs_a)          # positive control: the publish landed
    clear_b = _stays_clear(obs_b)
    check("MP-6 isolation: run A's STOP never reaches run B", saw_a and clear_b)
    obs_a.close(); obs_b.close()

    # MP-7
    rid_stale = "test-stale"
    doomed = BSS(RABBIT_HOST, rid_stale)
    doomed.set()
    doomed.close()                    # its exclusive queue dies with it
    fresh = BSS(RABBIT_HOST, rid_stale)
    check("MP-7 staleness: a torn-down run's STOP is invisible to a fresh one",
          _stays_clear(fresh))
    fresh.close()

    # MP-8
    max_gen = 200
    barrier, out_q = mp.Barrier(2), mp.Queue()
    rid_halt = "test-halt"
    # island 0 targets 0.70 (reached in a few generations); island 1 targets
    # 1.0, which 200 generations at Npop=80 cannot reach.
    p0 = mp.Process(target=_halt_proc,
                    args=(0, rid_halt, RABBIT_HOST, 0.70, max_gen, barrier, out_q))
    p1 = mp.Process(target=_halt_proc,
                    args=(1, rid_halt, RABBIT_HOST, 1.0, max_gen, barrier, out_q))
    p0.start(); p1.start()
    got = [out_q.get(timeout=300), out_q.get(timeout=300)]
    p0.join(timeout=60); p1.join(timeout=60)
    by_idx = {d["i"]: d for d in got}
    follower = by_idx[1]["gens"]
    ok = (0 < follower < max_gen           # halted, but not at generation 0
          and by_idx[1]["best"] < 1.0      # never reached a target of its own
          and by_idx[0]["gens"] < max_gen)
    check(f"MP-8 cross-process halt (publisher gens={by_idx[0]['gens']}, "
          f"follower gens={follower}/{max_gen})", ok)

    # MP-9
    out_dir = Path(tempfile.mkdtemp(prefix="multipod_e2e_"))
    proc = subprocess.run(
        [sys.executable, "run_islands.py", "--quick", "--broker", "rabbitmq",
         "--stop", "broker", "--rabbit-host", RABBIT_HOST,
         "--out", str(out_dir)],
        capture_output=True, text=True, timeout=900)
    label = "npop80_P60_islandI2"
    runs_file = out_dir / f"{label}_runs.json"
    if proc.returncode != 0 or not runs_file.exists():
        check(f"MP-9 end-to-end --quick over the broker (rc={proc.returncode})",
              False)
        print(f"        stdout tail: {proc.stdout[-600:]}")
        print(f"        stderr tail: {proc.stderr[-600:]}")
    else:
        rows = json.loads(runs_file.read_text())
        summary = json.loads((out_dir / f"{label}_summary.json").read_text())
        walls = [r["wall_time_s"] for r in rows]
        # --quick cannot reach fitness 1.0 (an exact 256-bit match), so every
        # island must burn its full 60 generations. Anything less means a
        # spurious or leaked STOP.
        ok = (len(rows) == 2
              and all(r["generations_run"] == 60 for r in rows)
              and all(r["migrants_sent"] > 0 and r["migrants_received"] > 0
                      for r in rows)
              and all(0.0 < w < 300.0 for w in walls)
              and summary["optimum_success_rate"] == 0.0)
        check(f"MP-9 end-to-end --quick over the broker "
              f"(2 runs, 60/60 gens, wall {min(walls):.2f}-{max(walls):.2f}s)",
              ok)

    print()
    if failures:
        print(f"FAILED: {failures}")
        sys.exit(1)
    print("ALL MULTIPOD CHECKS PASS")
