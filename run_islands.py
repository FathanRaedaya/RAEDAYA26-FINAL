"""Phase 3 island model runner: runs every island cell N_RUNS times, spawning
I island processes per run wired in a ring, and persists per-run, summary,
and convergence JSON."""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import sys
import time
import uuid
from pathlib import Path

import config
from ga import (BitFlipMutation, EngineConfig, Termination,
                TournamentSelection, TwoPointCrossover)
from services.island_results import (aggregate_island_run,
                                     build_island_summary,
                                     cell_label,
                                     partition_population)

FILE_KINDS = ("runs", "summary", "convergence")


def check_no_existing_results(out_dir: Path, cells: list[tuple[int, int, int]]) -> None:
    """Refuse to run if any target cell's output files already exist."""
    existing = [out_dir / f"{cell_label(npop, peaks, islands)}_{kind}.json"
                for npop, peaks, islands in cells for kind in FILE_KINDS
                if (out_dir / f"{cell_label(npop, peaks, islands)}_{kind}.json").exists()]
    if existing:
        listing = "\n  ".join(str(f) for f in existing)
        print(f"ABORT: output files already exist (existing results are "
              f"never overwritten):\n  {listing}\npoint --out at a fresh "
              f"directory", file=sys.stderr)
        raise SystemExit(1)


# island process
def _build_engine(subpop: int, max_generations: int) -> EngineConfig:
    return EngineConfig(
        population_size=subpop,
        elitism=config.ELITE_SIZE,
        selection=TournamentSelection(k=config.TOURNAMENT_K),
        crossover=TwoPointCrossover(rate=config.CROSSOVER_RATE),
        mutation=BitFlipMutation(),
        termination=Termination(max_generations, target_fitness=config.OPTIMUM),
    )


def _island_process(island_index, island_count, subpop, npop, peaks, run_index,
                    peak_seed, max_generations, fitness_mode, fitness_target,
                    broker, rabbit_host, run_id, inbox, outbox,
                    optimum_event, result_q, stop_mode="mp"):
    """One island: builds its own fitness client and migration channel, runs
    the GA, and returns its result row on result_q."""
    from dataclasses import asdict

    from services.island import IslandGA
    from services.migration import (BrokerStopSignal, MigrationPolicy,
                                    QueueMigrationChannel, RabbitMQChannel)

    if fitness_mode == "grpc":
        from services.fitness_client import GrpcFitnessClient
        target = fitness_target.replace("{i}", str(island_index))
        client = GrpcFitnessClient(target, config.CHROMOSOME_LENGTH,
                                   peaks, peak_seed)
    else:
        from services.fitness_client import InProcessFitnessClient
        client = InProcessFitnessClient(config.CHROMOSOME_LENGTH,
                                        peaks, peak_seed)

    if broker == "rabbitmq":
        channel = RabbitMQChannel(rabbit_host, run_id, island_index,
                                  island_count)
    else:
        channel = QueueMigrationChannel(inbox, outbox)

    policy = MigrationPolicy(channel,
                             interval=config.MIGRATION_INTERVAL,
                             size=config.MIGRATION_SIZE,
                             tournament_k=config.TOURNAMENT_K)

    # Broker connections are not picklable, so the stop signal is built here
    # in the child, same as the migration channel above.
    stop_signal = None
    if stop_mode == "broker":
        stop_signal = BrokerStopSignal(rabbit_host, run_id)
        optimum_event = stop_signal

    island_seed = config.derive_island_worker_seed(npop, peaks, run_index,
                                                   island_index)
    ga = IslandGA(client, _build_engine(subpop, max_generations),
                  migration=policy, optimum_event=optimum_event)

    loop_start = time.time()
    result = ga.run(run_index=run_index, peak_seed=peak_seed,
                    worker_seed=island_seed,
                    configuration=f"island-I{island_count}")
    loop_end = time.time()
    client.close()
    channel.close()
    if stop_signal is not None:
        stop_signal.close()

    result_q.put({
        "island": island_index,
        "loop_start": loop_start,
        "loop_end": loop_end,
        "sent": policy.sent,
        "received": policy.received,
        "row": result.summary_dict(),
        "convergence": [asdict(g) for g in result.convergence],
    })


#  One run = I islands in parallel
def run_once(npop, peaks, island_count, run_index, max_generations,
             fitness_mode, fitness_target, broker, rabbit_host,
             stop_mode="mp"):
    peak_seed, _ = config.derive_seeds(npop, peaks, run_index)
    subpops = partition_population(npop, island_count)

    queues = [mp.Queue() for _ in range(island_count)] \
        if broker != "rabbitmq" else [None] * island_count
    # With stop_mode="broker" each island builds its own BrokerStopSignal
    # instead, so nothing shared is handed to the children.
    optimum_event = mp.Event() if stop_mode != "broker" else None
    result_q = mp.Queue()
    run_id = uuid.uuid4().hex[:8]

    procs = []
    for i in range(island_count):
        inbox = queues[i]
        outbox = queues[(i + 1) % island_count] if broker != "rabbitmq" else None
        p = mp.Process(target=_island_process, args=(
            i, island_count, subpops[i], npop, peaks, run_index, peak_seed,
            max_generations, fitness_mode, fitness_target, broker,
            rabbit_host, run_id, inbox, outbox, optimum_event, result_q,
            stop_mode))
        p.start()
        procs.append(p)

    islands = [result_q.get() for _ in range(island_count)]
    for p in procs:
        p.join()

    return aggregate_island_run(islands, npop, peaks, island_count, run_index,
                                peak_seed, max_generations)


def run_cell(npop, peaks, island_count, n_runs, max_generations, out_dir,
             fitness_mode, fitness_target, broker, rabbit_host,
             stop_mode="mp"):
    label = f"npop{npop}_P{peaks}_islandI{island_count}"
    print(f"== {label}  (Npop={npop}, P={peaks}, I={island_count}) ==")
    rows, conv = [], {}
    for i in range(n_runs):
        row, per_island = run_once(npop, peaks, island_count, i,
                                   max_generations, fitness_mode,
                                   fitness_target, broker, rabbit_host,
                                   stop_mode)
        rows.append(row)
        conv[str(i)] = per_island
        print(f"  run {i + 1:>2}/{n_runs}  best={row['final_best_fitness']:6.4f}  "
              f"gens={row['generations_run']:>3}  wall={row['wall_time_s']:7.3f}s  "
              f"migr(sent/recv)={row['migrants_sent']}/{row['migrants_received']}  "
              f"opt={row['optimum_reached']}")

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{label}_runs.json").write_text(json.dumps(rows, indent=2))
    summary = build_island_summary(rows, island_count)
    (out_dir / f"{label}_summary.json").write_text(json.dumps(summary, indent=2))
    (out_dir / f"{label}_convergence.json").write_text(json.dumps(conv))

    print(f"\n  best fitness  : {summary['final_best_fitness']['mean']:.4f} "
          f"+/- {summary['final_best_fitness']['std']:.4f}")
    print(f"  success rate  : {summary['optimum_success_rate'] * 100:.0f}%")
    print(f"  wall time (s) : {summary['wall_time_s']['mean']:.3f} "
          f"+/- {summary['wall_time_s']['std']:.3f}")
    print(f"  migration (s) : {summary['migration_overhead_total_s']['mean']:.4f}\n")


def main():
    ap = argparse.ArgumentParser(description="Phase 3 Island Model runner.")
    ap.add_argument("--islands", type=int, default=None)
    ap.add_argument("--npop", type=int, default=None)
    ap.add_argument("--peaks", type=int, default=None)
    ap.add_argument("--runs", type=int, default=None)
    ap.add_argument("--quick", action="store_true",
                    help="2 islands, Npop=80, P=60, 2 runs, 60 gens")
    ap.add_argument("--e1", action="store_true",
                    help="I=4 across the E1 population sweep (P=100)")
    ap.add_argument("--e3", action="store_true",
                    help="island-count sweep {2,4,8,16} at Npop=500, P=100")
    ap.add_argument("--fitness", choices=("inprocess", "grpc"),
                    default="inprocess")
    ap.add_argument("--fitness-target", default="localhost:50051",
                    help="gRPC target; '{i}' expands to the island index")
    ap.add_argument("--broker", choices=("mp", "rabbitmq"), default="mp")
    ap.add_argument("--stop", choices=("mp", "broker"), default="mp",
                    help="global-stop transport: shared mp.Event (default) or "
                         "a RabbitMQ fanout exchange (required once islands "
                         "are separate pods and share no memory)")
    ap.add_argument("--rabbit-host", default="localhost")
    ap.add_argument("--out", default="results")
    args = ap.parse_args()

    # Without this, an unreachable broker kills the island children and the
    # parent blocks forever collecting results they will never send.
    if args.stop == "broker":
        try:
            from services.migration import BrokerStopSignal
            BrokerStopSignal(args.rabbit_host, "preflight").close()
        except Exception as e:
            ap.error(f"--stop broker needs a reachable RabbitMQ at "
                     f"{args.rabbit_host}:5672 ({type(e).__name__}: {e})")

    out_dir = Path(args.out)
    if args.quick:
        cells, n_runs, max_gen = [(80, 60, 2)], 2, 60
    elif args.e1:
        cells = [(c.population_size, c.peak_count, i)
                 for c, i in config.island_cells() if i == config.E1_ISLAND_COUNT]
        n_runs, max_gen = (args.runs or config.N_RUNS), config.MAX_GENERATIONS
    elif args.e3:
        cells = [(500, 100, i) for i in config.E3_ISLAND_COUNTS]
        n_runs, max_gen = (args.runs or config.N_RUNS), config.MAX_GENERATIONS
    else:
        if not (args.islands and args.npop and args.peaks):
            ap.error("need --islands, --npop and --peaks (or --quick/--e1/--e3)")
        cells = [(args.npop, args.peaks, args.islands)]
        n_runs, max_gen = (args.runs or config.N_RUNS), config.MAX_GENERATIONS

    check_no_existing_results(out_dir, cells)
    print(f"Island Model runner  |  cells={len(cells)}  runs/cell={n_runs}  "
          f"fitness={args.fitness}  broker={args.broker}\n")
    if args.stop == "broker":
        print(f"global stop        |  broker fanout on {args.rabbit_host} "
              f"(poll cost is inside measured wall-time, not compensated)\n")
    for npop, peaks, islands in cells:
        run_cell(npop, peaks, islands, n_runs, max_gen, out_dir,
                 args.fitness, args.fitness_target, args.broker,
                 args.rabbit_host, args.stop)
    print(f"Metrics written to ./{out_dir}/")


if __name__ == "__main__":
    main()
