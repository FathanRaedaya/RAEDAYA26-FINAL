"""Phase 1 monolithic baseline runner: runs every monolith cell N_RUNS times
and persists per-run, summary, and convergence JSON."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

from ga import MonolithicGA, aggregate
from ga.instrumentation import RunResult
import config

FILE_KINDS = ("runs", "summary", "convergence")


def check_no_existing_results(out_dir: Path, cells: list[config.Cell]) -> None:
    """Refuse to run if any target cell's output files already exist."""
    existing = [out_dir / f"{cell.label}_{kind}.json"
                for cell in cells for kind in FILE_KINDS
                if (out_dir / f"{cell.label}_{kind}.json").exists()]
    if existing:
        listing = "\n  ".join(str(f) for f in existing)
        print(f"ABORT: output files already exist (existing results are "
              f"never overwritten):\n  {listing}\npoint --out at a fresh "
              f"directory", file=sys.stderr)
        raise SystemExit(1)


def run_cell(cell: config.Cell, n_runs: int, max_gen: int | None) -> list[RunResult]:
    results: list[RunResult] = []
    for i in range(n_runs):
        peak_seed, worker_seed = config.derive_seeds(
            cell.population_size, cell.peak_count, i
        )
        fitness = config.build_fitness(cell, peak_seed)
        engine_cfg = config.build_engine(cell, max_gen)
        ga = MonolithicGA(fitness, engine_cfg)
        r = ga.run(run_index=i, peak_seed=peak_seed, worker_seed=worker_seed,
                   configuration="monolithic")
        results.append(r)
        print(
            f"  run {i + 1:>2}/{n_runs}  "
            f"best={r.final_best_fitness:6.4f}  "
            f"gens={r.generations_run:>3}  "
            f"wall={r.wall_time_s:7.3f}s  "
            f"thr={r.evaluation_throughput:8.0f} ev/s  "
            f"opt={r.optimum_reached}"
        )
    return results


def persist(out_dir: Path, label: str, results: list[RunResult], summary: dict) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = [r.summary_dict() for r in results]
    (out_dir / f"{label}_runs.json").write_text(json.dumps(rows, indent=2))
    (out_dir / f"{label}_summary.json").write_text(json.dumps(summary, indent=2))
    traj = {str(r.run_index): [asdict(g) for g in r.convergence] for r in results}
    (out_dir / f"{label}_convergence.json").write_text(json.dumps(traj))


def print_summary(summary: dict) -> None:
    def fmt(stat):
        return f"{stat['mean']:.4f} +/- {stat['std']:.4f}"

    print(f"\n  configuration         : {summary['configuration']}")
    print(f"  problem               : {summary['problem']}")
    print(f"  runs                  : {summary['runs']}")
    print(f"  final best fitness    : {fmt(summary['final_best_fitness'])}")
    print(f"  optimum success rate  : {summary['optimum_success_rate'] * 100:.0f}%")
    if summary["generations_to_optimum"]:
        print(f"  gens to optimum       : {fmt(summary['generations_to_optimum'])}")
    print(f"  wall time (s)         : {fmt(summary['wall_time_s'])}")
    print(f"  cpu time (s)          : {fmt(summary['cpu_time_s'])}")
    print(f"  peak memory (MB)      : {fmt(summary['peak_rss_mb'])}")
    print(f"  throughput (ev/s)     : {fmt(summary['evaluation_throughput'])}")


def selftest() -> int:
    """Run OneMax; the engine must reach the known optimum. Returns exit code."""
    from problems import OneMax
    from ga import (EngineConfig, BitFlipMutation, Termination,
                    TournamentSelection, TwoPointCrossover)
    fit = OneMax(length=80)
    cfg = EngineConfig(
        population_size=60,
        elitism=config.ELITE_SIZE,
        selection=TournamentSelection(k=config.TOURNAMENT_K),
        crossover=TwoPointCrossover(rate=config.CROSSOVER_RATE),
        mutation=BitFlipMutation(),
        termination=Termination(max_generations=200, target_fitness=fit.optimum),
    )
    ga = MonolithicGA(fit, cfg)
    r = ga.run(run_index=0, peak_seed=0, worker_seed=42, configuration="selftest")
    ok = r.final_best_fitness == fit.optimum
    print(f"[selftest] OneMax(L=80) best={r.final_best_fitness:.0f}/{fit.optimum:.0f} "
          f"in {r.generations_run} gens -> {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase 1 monolithic GA baseline.")
    parser.add_argument("--runs", type=int, default=None, help="runs per cell")
    parser.add_argument("--npop", type=int, default=None, help="single cell: population size")
    parser.add_argument("--peaks", type=int, default=None, help="single cell: peak count P")
    parser.add_argument("--quick", action="store_true", help="1 cell, 3 runs, 60 gens")
    parser.add_argument("--selftest", action="store_true", help="OneMax sanity check")
    parser.add_argument("--out", type=str, default="results", help="output directory")
    args = parser.parse_args()

    if args.selftest:
        raise SystemExit(selftest())

    if args.quick:
        cells, n_runs, max_gen = [config.Cell(100, 100)], 3, 60
    elif args.npop and args.peaks:
        cells, n_runs, max_gen = [config.Cell(args.npop, args.peaks)], (args.runs or config.N_RUNS), None
    else:
        cells, n_runs, max_gen = config.monolith_cells(), (args.runs or config.N_RUNS), None

    out_dir = Path(args.out)
    check_no_existing_results(out_dir, cells)
    print(f"Monolithic GA baseline  |  cells={len(cells)}  runs/cell={n_runs}  "
          f"max_gen={max_gen or config.MAX_GENERATIONS}\n")

    for cell in cells:
        print(f"== {cell.label}  (Npop={cell.population_size}, P={cell.peak_count}) ==")
        results = run_cell(cell, n_runs, max_gen)
        summary = aggregate(results)
        persist(out_dir, cell.label, results, summary)
        print_summary(summary)
        print()

    print(f"Metrics written to ./{out_dir}/")


if __name__ == "__main__":
    main()
