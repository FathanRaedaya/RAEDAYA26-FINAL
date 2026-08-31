"""Shared island-run aggregation: I island results collapsed into one run row.

Used by both run_islands.py (local processes) and the orchestrator's island
mode (pods), so a run row means the same thing in either path.

Per-island payload shape, identical in both paths:
    {"island": int, "loop_start": float, "loop_end": float,
     "sent": int, "received": int, "row": dict, "convergence": list}
"""

from __future__ import annotations

from statistics import pstdev

import config
from regenerate_summaries import build_summary


def partition_population(npop: int, island_count: int) -> list[int]:
    """Equal partition; any remainder goes to the first islands."""
    base, rem = divmod(npop, island_count)
    return [base + (1 if i < rem else 0) for i in range(island_count)]


def aggregate_island_run(islands: list[dict], npop: int, peaks: int,
                         island_count: int, run_index: int, peak_seed: int,
                         max_generations: int) -> tuple[dict, dict]:
    """Collapse I island payloads into one run row in the shared schema.

    Wall time spans the earliest island loop start to the latest loop end, so
    it measures the run as a whole rather than any single island. Evaluations
    and migration overhead sum across islands; the best fitness is global.
    """
    islands = sorted(islands, key=lambda d: d["island"])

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


def build_island_summary(rows: list[dict], island_count: int) -> dict:
    """Cell summary in the shared schema, plus the island-only fields."""
    summary = build_summary(rows)
    summary["island_count"] = island_count
    summary["migration_overhead_total_s"] = {
        "mean": sum(r["migration_overhead_total_s"] for r in rows) / len(rows),
        "std": 0.0 if len(rows) < 2 else pstdev(
            [r["migration_overhead_total_s"] for r in rows]),
    }
    return summary


def cell_label(npop: int, peaks: int, island_count: int) -> str:
    return f"npop{npop}_P{peaks}_islandI{island_count}"
