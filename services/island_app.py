"""Island pod entrypoint: runs ONE island of the Phase 3 model as a pod's main
process. Identity and parameters come entirely from the environment. A pod
island and a local-process island run the same algorithm.

Environment:
  ISLAND_INDEX      this island's index; defaults to the ordinal parsed from
                    the StatefulSet pod hostname (island-worker-3 -> 3)
  ISLAND_COUNT      I, the number of islands in the ring
  RUN_ID            experiment id; each run gets RUN_ID-r<run_index> so queues
                    and stop exchanges never span runs
  RABBIT_HOST       broker host (default rabbitmq)
  FITNESS_TARGET    gRPC target, or "inprocess" to skip the fitness service
  ORCHESTRATOR_URL  base URL to POST results to
  NPOP, PEAKS       cell parameters
  RUN_INDEX, RUNS   first run index and how many consecutive runs to perform
  MAX_GENERATIONS   generation cap per run
  IDLE_AFTER_COMPLETE  when "1", block instead of exiting once all runs are done

Run:  ISLAND_COUNT=4 NPOP=500 PEAKS=100 python -m services.island_app
"""

from __future__ import annotations

import os
import socket
import sys
import time
from dataclasses import asdict

import requests

import config
from ga import (BitFlipMutation, EngineConfig, Termination,
                TournamentSelection, TwoPointCrossover)
from services.island import IslandGA
from services.island_results import partition_population
from services.migration import (BrokerStopSignal, MigrationPolicy,
                                RabbitMQChannel)


def _island_index() -> int:
    """Explicit override first, else the StatefulSet ordinal in the hostname."""
    explicit = os.environ.get("ISLAND_INDEX")
    if explicit is not None and explicit != "":
        return int(explicit)
    hostname = os.environ.get("HOSTNAME") or socket.gethostname()
    ordinal = hostname.rsplit("-", 1)[-1]
    if not ordinal.isdigit():
        raise RuntimeError(
            f"cannot derive ISLAND_INDEX from hostname {hostname!r}; "
            f"set ISLAND_INDEX explicitly")
    return int(ordinal)


def _build_engine(subpop: int, max_generations: int) -> EngineConfig:
    """Identical to run_islands._build_engine, so pod and local islands agree."""
    return EngineConfig(
        population_size=subpop,
        elitism=config.ELITE_SIZE,
        selection=TournamentSelection(k=config.TOURNAMENT_K),
        crossover=TwoPointCrossover(rate=config.CROSSOVER_RATE),
        mutation=BitFlipMutation(),
        termination=Termination(max_generations, target_fitness=config.OPTIMUM),
    )


def _build_client(peaks: int, peak_seed: int, target: str, index: int):
    if target == "inprocess":
        from services.fitness_client import InProcessFitnessClient
        return InProcessFitnessClient(config.CHROMOSOME_LENGTH, peaks, peak_seed)
    from services.fitness_client import GrpcFitnessClient
    return GrpcFitnessClient(target.replace("{i}", str(index)),
                             config.CHROMOSOME_LENGTH, peaks, peak_seed)


def _post_result(base_url: str, run_id: str, payload: dict,
                 attempts: int = 30) -> None:
    """Deliver this island's result. Retried: the run is worthless if one
    island's row is lost, and the orchestrator may still be starting."""
    url = f"{base_url.rstrip('/')}/island-runs/{run_id}/results"
    last = None
    for attempt in range(attempts):
        try:
            resp = requests.post(url, json=payload, timeout=30)
            if resp.status_code < 500:
                resp.raise_for_status()
                return
            last = f"HTTP {resp.status_code}"
        except Exception as e:
            last = f"{type(e).__name__}: {e}"
        time.sleep(min(2 ** attempt, 10))
    raise RuntimeError(f"could not post result to {url} after {attempts} "
                       f"attempts ({last})")


def _await_gate(base_url: str, run_id: str, index: int, count: int,
                timeout: float) -> None:
    """Start barrier: register as ready for this run and block until all I
    islands have. Keeps pod start stagger out of the measured wall time, keeps
    the ring whole before anyone migrates, and stops a fast island entering
    run n+1 while a slow one is still in run n."""
    base = f"{base_url.rstrip('/')}/island-runs/{run_id}"
    deadline = time.time() + timeout
    announced = False
    while time.time() < deadline:
        try:
            resp = requests.post(f"{base}/ready",
                                 json={"island": index, "island_count": count},
                                 timeout=10)
            if resp.ok:
                body = resp.json()
                if body.get("open"):
                    return
                if not announced:
                    print(f"  waiting at gate for run {run_id}: "
                          f"{body.get('ready')}/{body.get('expected')} islands "
                          f"ready", flush=True)
                    announced = True
        except Exception:
            pass          # orchestrator may still be starting
        # Polled tightly: whatever skew remains between the gate opening and an
        # island noticing lands inside the run's measured wall time.
        time.sleep(0.05)
    raise RuntimeError(f"gate for {run_id} did not open within {timeout}s")


def _retry(what: str, build, attempts: int = 30):
    """Broker connections race pod start-up: rabbitmq may not be accepting AMQP
    yet when an island's container starts. Retry rather than crash-loop."""
    last = None
    for attempt in range(attempts):
        try:
            return build()
        except Exception as e:
            last = f"{type(e).__name__}: {e}"
            time.sleep(min(2 ** attempt, 10))
    raise RuntimeError(f"could not establish {what} after {attempts} attempts "
                       f"({last})")


def run_one(index: int, count: int, npop: int, peaks: int, run_index: int,
            max_generations: int, rabbit_host: str, fitness_target: str,
            run_id: str, gate=None) -> dict:
    """One island of one run. Returns the payload shape that
    island_results.aggregate_island_run consumes, identical to the dict
    run_islands._island_process puts on its result queue.

    gate, if given, is called after this island's transport exists but before
    it starts evolving.
    """
    peak_seed, _ = config.derive_seeds(npop, peaks, run_index)
    subpop = partition_population(npop, count)[index]

    client = _build_client(peaks, peak_seed, fitness_target, index)
    channel = _retry("migration channel",
                     lambda: RabbitMQChannel(rabbit_host, run_id, index, count))
    policy = MigrationPolicy(channel, interval=config.MIGRATION_INTERVAL,
                             size=config.MIGRATION_SIZE,
                             tournament_k=config.TOURNAMENT_K)
    stop_signal = _retry("stop signal",
                         lambda: BrokerStopSignal(rabbit_host, run_id))

    island_seed = config.derive_island_worker_seed(npop, peaks, run_index,
                                                   index)
    ga = IslandGA(client, _build_engine(subpop, max_generations),
                  migration=policy, optimum_event=stop_signal)

    # The gate comes AFTER transport setup, never before. RabbitMQChannel purges
    # its own inbox on construction to keep a previous run's migrants out; if an
    # island were still constructing while a neighbour had already started
    # evolving, that purge would delete migrants the neighbour had just sent.
    # Setting up first means every queue is declared and purged, and every stop
    # queue is bound, before any island reaches generation 1.
    if gate is not None:
        gate()

    loop_start = time.time()
    result = ga.run(run_index=run_index, peak_seed=peak_seed,
                    worker_seed=island_seed,
                    configuration=f"island-I{count}")
    loop_end = time.time()

    client.close()
    channel.close()
    stop_signal.close()

    return {
        "island": index,
        "loop_start": loop_start,
        "loop_end": loop_end,
        "sent": policy.sent,
        "received": policy.received,
        "row": result.summary_dict(),
        "convergence": [asdict(g) for g in result.convergence],
    }


def main() -> int:
    index = _island_index()
    count = int(os.environ.get("ISLAND_COUNT", "4"))
    npop = int(os.environ.get("NPOP", "500"))
    peaks = int(os.environ.get("PEAKS", "100"))
    first_run = int(os.environ.get("RUN_INDEX", "0"))
    runs = int(os.environ.get("RUNS", "1"))
    max_generations = int(os.environ.get("MAX_GENERATIONS",
                                         str(config.MAX_GENERATIONS)))
    rabbit_host = os.environ.get("RABBIT_HOST", "rabbitmq")
    fitness_target = os.environ.get("FITNESS_TARGET", "fitness-service:50051")
    orchestrator = os.environ.get("ORCHESTRATOR_URL",
                                  "http://orchestrator:8080")
    base_run_id = os.environ.get("RUN_ID", "multipod")
    barrier_timeout = float(os.environ.get("BARRIER_TIMEOUT_S", "3600"))

    print(f"island {index}/{count}  Npop={npop} P={peaks} G={max_generations}  "
          f"runs={first_run}..{first_run + runs - 1}\n"
          f"  broker={rabbit_host}  fitness={fitness_target}  "
          f"orchestrator={orchestrator}", flush=True)

    for run_index in range(first_run, first_run + runs):
        # Per-run scoping: migration queues and the stop exchange must not
        # carry anything from a previous run into this one.
        run_id = f"{base_run_id}-r{run_index}"
        payload = run_one(
            index, count, npop, peaks, run_index, max_generations,
            rabbit_host, fitness_target, run_id,
            gate=lambda: _await_gate(orchestrator, run_id, index, count,
                                     barrier_timeout))
        payload.update(island_count=count, population_size=npop,
                       peak_count=peaks, run_index=run_index,
                       max_generations=max_generations)
        print(f"  run {run_index}: best={payload['row']['final_best_fitness']:.4f} "
              f"gens={payload['row']['generations_run']} "
              f"migr={payload['sent']}/{payload['received']}", flush=True)
        _post_result(orchestrator, run_id, payload)

    print(f"island {index} complete ({runs} run(s))", flush=True)

    # A StatefulSet pod's restartPolicy is always Always, so a container that
    # exits 0 is restarted and would replay every run. Idling keeps the pod
    # Running until the StatefulSet is scaled to 0. Exiting 0 is still the
    # default, for running this module as a plain container or a Job.
    if os.environ.get("IDLE_AFTER_COMPLETE") == "1":
        print("idling (IDLE_AFTER_COMPLETE=1). Scale the StatefulSet to 0 "
              "to release the pods", flush=True)
        while True:
            time.sleep(3600)
    return 0


if __name__ == "__main__":
    sys.exit(main())
