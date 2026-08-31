"""Rebuild every *_summary.json from its *_runs.json to a unified schema.
Recomputes from raw runs only; never re-runs an experiment.
Usage:  python regenerate_summaries.py --results results [--dry-run]
"""

from __future__ import annotations

import argparse
import glob
import json
import os
from statistics import mean, pstdev


def _ms(values: list[float]) -> dict:
    vals = [v for v in values if v is not None]
    if not vals:
        return {"mean": None, "std": None}
    return {"mean": mean(vals), "std": pstdev(vals) if len(vals) > 1 else 0.0}


def build_summary(rows: list[dict]) -> dict:
    r0 = rows[0]
    reached = [r for r in rows if r.get("optimum_reached")]

    summary = {
        "configuration": r0["configuration"],
        "problem": r0["problem"],
        "population_size": r0["population_size"],
        "peak_count": r0["peak_count"],
        "runs": len(rows),
        "final_best_fitness": _ms([r["final_best_fitness"] for r in rows]),
        "wall_time_s": _ms([r["wall_time_s"] for r in rows]),
        "cpu_time_s": _ms([r["cpu_time_s"] for r in rows]),
        "peak_rss_mb": _ms([r["peak_rss_mb"] for r in rows]),
        "evaluation_throughput": _ms([r["evaluation_throughput"] for r in rows]),
        "total_evaluations": _ms([r["total_evaluations"] for r in rows]),
        "optimum_success_rate": len(reached) / len(rows),
        "generations_to_optimum": (
            _ms([r["generations_to_optimum"] for r in reached]) if reached else None
        ),
    }
    # Only include latency if the runs actually recorded it (microservices).
    lat = [r.get("grpc_latency_mean_ms") for r in rows]
    if any(v is not None for v in lat):
        summary["grpc_latency_mean_ms"] = _ms(lat)
    # Island cells: preserve island_count and migration overhead, matching
    # services.island_results.build_island_summary's computation.
    if r0.get("island_count") is not None:
        summary["island_count"] = r0["island_count"]
        summary["migration_overhead_total_s"] = {
            "mean": sum(r["migration_overhead_total_s"] for r in rows) / len(rows),
            "std": 0.0 if len(rows) < 2 else pstdev(
                [r["migration_overhead_total_s"] for r in rows]),
        }
    return summary


def main() -> None:
    ap = argparse.ArgumentParser(description="Rebuild summary files from runs.")
    ap.add_argument("--results", default="results", help="results directory")
    ap.add_argument("--dry-run", action="store_true",
                    help="report what would change without writing")
    args = ap.parse_args()

    run_files = sorted(glob.glob(os.path.join(args.results, "*_runs.json")))
    if not run_files:
        print(f"No *_runs.json found in '{args.results}'.")
        return

    print(f"Found {len(run_files)} runs files.\n")
    for runs_path in run_files:
        rows = json.load(open(runs_path))
        if not rows:
            print(f"  SKIP (empty): {os.path.basename(runs_path)}")
            continue
        summary = build_summary(rows)
        summary_path = runs_path.replace("_runs.json", "_summary.json")

        label = os.path.basename(summary_path)
        cfg = summary["configuration"]
        n = summary["runs"]
        added = [k for k in ("cpu_time_s", "peak_rss_mb", "total_evaluations")
                 if not os.path.exists(summary_path)
                 or k not in json.load(open(summary_path))]
        note = f"  (+{','.join(added)})" if added else "  (already complete)"

        if args.dry_run:
            print(f"  would write {label:<45} {cfg:<13} runs={n}{note}")
        else:
            json.dump(summary, open(summary_path, "w"), indent=2)
            print(f"  wrote {label:<45} {cfg:<13} runs={n}{note}")

    print("\nDone." + ("  (dry run -- nothing written)" if args.dry_run else ""))


if __name__ == "__main__":
    main()
