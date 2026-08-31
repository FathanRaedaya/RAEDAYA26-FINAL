"""Orchestrator service: accepts experiment specs, dispatches runs to the
GA Worker, aggregates and persists results. Coordination only, no GA logic.
Run:  WORKER_URL=http://localhost:8081 python -m services.orchestrator_app --port 8080
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import uuid
from pathlib import Path
from statistics import mean, pstdev

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

_experiments: dict[str, dict] = {}
_lock = threading.Lock()

WORKER_URL = os.environ.get("WORKER_URL", "http://localhost:8081")
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", "results"))


def _aggregate(rows: list[dict]) -> dict:
    """Mean +/- std over headline metrics from the workers' JSON rows."""
    def ms(key):
        vals = [r[key] for r in rows]
        return {"mean": mean(vals), "std": pstdev(vals) if len(vals) > 1 else 0.0}

    reached = [r for r in rows if r["optimum_reached"]]
    out = {
        "configuration": rows[0]["configuration"],
        "problem": rows[0]["problem"],
        "population_size": rows[0]["population_size"],
        "peak_count": rows[0]["peak_count"],
        "runs": len(rows),
        "final_best_fitness": ms("final_best_fitness"),
        "wall_time_s": ms("wall_time_s"),
        "cpu_time_s": ms("cpu_time_s"),
        "peak_rss_mb": ms("peak_rss_mb"),
        "evaluation_throughput": ms("evaluation_throughput"),
        "total_evaluations": ms("total_evaluations"),
        "optimum_success_rate": len(reached) / len(rows),
    }
    if rows[0].get("grpc_latency_mean_ms") is not None:
        lat = [r["grpc_latency_mean_ms"] for r in rows]
        out["grpc_latency_mean_ms"] = {
            "mean": mean(lat), "std": pstdev(lat) if len(lat) > 1 else 0.0}
    if reached:
        g = [r["generations_to_optimum"] for r in reached]
        out["generations_to_optimum"] = {
            "mean": mean(g), "std": pstdev(g) if len(g) > 1 else 0.0}
    return out


def _execute(experiment_id: str, spec: dict) -> None:
    """Background thread: dispatch runs sequentially, aggregate, persist."""
    exp = _experiments[experiment_id]
    rows: list[dict] = []
    callback = (spec.get("self_url", "http://localhost:8080")
                + f"/metrics/{experiment_id}")
    try:
        for i in range(spec["runs"]):
            body = {
                "population_size": spec["population_size"],
                "peak_count": spec["peak_count"],
                "run_index": i,
                "max_generations": spec.get("max_generations"),
                "metrics_callback": callback,
                "metrics_interval": spec.get("metrics_interval", 10),
            }
            body = {k: v for k, v in body.items() if v is not None}
            resp = requests.post(f"{WORKER_URL}/run", json=body, timeout=3600)
            resp.raise_for_status()
            rows.append(resp.json())
            with _lock:
                exp["completed_runs"] = len(rows)

        summary = _aggregate(rows)
        label = f"npop{spec['population_size']}_P{spec['peak_count']}_microservices"
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        (OUTPUT_DIR / f"{label}_runs.json").write_text(json.dumps(
            [{k: v for k, v in r.items() if k != "convergence"} for r in rows],
            indent=2))
        (OUTPUT_DIR / f"{label}_summary.json").write_text(json.dumps(summary, indent=2))
        (OUTPUT_DIR / f"{label}_convergence.json").write_text(json.dumps(
            {str(r["run_index"]): r["convergence"] for r in rows}))
        with _lock:
            exp.update(status="complete", summary=summary, rows=rows)
    except Exception as e:
        with _lock:
            exp.update(status="failed", error=str(e))


@app.post("/experiments")
def submit():
    spec = request.get_json(force=True)
    for key in ("population_size", "peak_count", "runs"):
        if key not in spec:
            return jsonify({"error": f"missing field: {key}"}), 400
    experiment_id = uuid.uuid4().hex[:12]
    with _lock:
        _experiments[experiment_id] = {
            "status": "running", "spec": spec, "completed_runs": 0,
            "metrics_stream": [],
        }
    threading.Thread(target=_execute, args=(experiment_id, spec), daemon=True).start()
    return jsonify({"experiment_id": experiment_id}), 202


@app.get("/experiments/<experiment_id>")
def status(experiment_id):
    exp = _experiments.get(experiment_id)
    if exp is None:
        return jsonify({"error": "unknown experiment"}), 404
    with _lock:
        out = {"status": exp["status"], "spec": exp["spec"],
               "completed_runs": exp["completed_runs"],
               "streamed_metric_count": len(exp["metrics_stream"])}
        if "summary" in exp:
            out["summary"] = exp["summary"]
        if "error" in exp:
            out["error"] = exp["error"]
    return jsonify(out)


@app.get("/experiments/<experiment_id>/runs")
def runs(experiment_id):
    exp = _experiments.get(experiment_id)
    if exp is None or "rows" not in exp:
        return jsonify({"error": "not available"}), 404
    return jsonify(exp["rows"])


@app.post("/metrics/<experiment_id>")
def metrics(experiment_id):
    """Streamed per-generation metrics from workers, kept for live status.
    The callback URL carries the experiment id so concurrent experiments
    cannot claim each other's metrics."""
    exp = _experiments.get(experiment_id)
    if exp is None:
        return jsonify({"error": "unknown experiment"}), 404
    payload = request.get_json(silent=True) or {}
    with _lock:
        exp["metrics_stream"].append(payload)
    return jsonify({"ok": True})


#  Island-experiment mode (Phase 3 as pods)
#
#  Islands are started by the StatefulSet, not by this service: each island
#  POSTs its own result and the run is complete once island_count distinct
#  islands have reported. Aggregation is delegated to services.island_results,
#  the same code run_islands.py uses.
#
#  config and island_results are imported lazily: the Phase 2 orchestrator
#  image contains only orchestrator_app.py, and a module-level import of
#  config would stop it from starting.

ISLAND_OUTPUT_DIR = Path(os.environ.get("ISLAND_OUTPUT_DIR", "results_multipod"))

_island_runs: dict[str, dict] = {}    # run_id -> one run's islands
_island_cells: dict[str, dict] = {}   # cell label -> rows and convergence


def _island_detail(islands: dict) -> dict:
    """Per-island timings and counters for one run, plus the two derived spans
    the aggregated wall time is built from, so earliest-start-to-latest-end can
    be checked by hand, and pod start stagger seen directly."""
    payloads = sorted(islands.values(), key=lambda d: d["island"])
    starts = [p["loop_start"] for p in payloads]
    ends = [p["loop_end"] for p in payloads]
    carried = ("generations_run", "generations_to_optimum", "final_best_fitness",
               "optimum_reached", "total_evaluations", "cpu_time_s",
               "peak_rss_mb", "grpc_latency_mean_ms", "grpc_latency_max_ms",
               "migration_overhead_total_s")
    return {
        "islands": [
            {"island": p["island"], "loop_start": p["loop_start"],
             "loop_end": p["loop_end"],
             "loop_duration_s": p["loop_end"] - p["loop_start"],
             "migrants_sent": p["sent"], "migrants_received": p["received"],
             **{k: p["row"].get(k) for k in carried}}
            for p in payloads],
        "earliest_start": min(starts),
        "latest_end": max(ends),
        "wall_time_s": max(ends) - min(starts),
        # How far apart the islands actually began. The start gate exists to
        # keep this near zero; a large value would mean stagger leaked into
        # wall_time_s.
        "start_spread_s": max(starts) - min(starts),
        "end_spread_s": max(ends) - min(ends),
    }


def _persist_cell(label: str, cell: dict) -> None:
    """Rewrite the standard three files after every completed run, so a cell
    left half-finished still has valid results on disk."""
    from services.island_results import build_island_summary

    rows = [cell["rows"][k] for k in sorted(cell["rows"])]
    ISLAND_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    (ISLAND_OUTPUT_DIR / f"{label}_runs.json").write_text(
        json.dumps(rows, indent=2))
    (ISLAND_OUTPUT_DIR / f"{label}_summary.json").write_text(
        json.dumps(build_island_summary(rows, cell["island_count"]), indent=2))
    (ISLAND_OUTPUT_DIR / f"{label}_convergence.json").write_text(
        json.dumps({str(k): cell["conv"][k] for k in sorted(cell["conv"])}))
    # Supplementary per-island detail the aggregated run row collapses.
    # Written only in island-pod mode; the shared run-row schema is unchanged.
    (ISLAND_OUTPUT_DIR / f"{label}_islands.json").write_text(
        json.dumps({str(k): cell["islands"][k] for k in sorted(cell["islands"])},
                   indent=2))


@app.post("/island-runs/<run_id>/ready")
def island_ready(run_id):
    """Start barrier for one run. An island registers itself and learns whether
    the ring is complete; the gate opens only once all island_count islands have
    checked in, so no island starts measuring before the others exist."""
    payload = request.get_json(force=True)
    if "island" not in payload or "island_count" not in payload:
        return jsonify({"error": "missing field: island / island_count"}), 400
    count = int(payload["island_count"])

    with _lock:
        run = _island_runs.setdefault(run_id, {
            "expected": count, "islands": {}, "status": "pending",
            "ready": set()})
        run.setdefault("ready", set()).add(int(payload["island"]))
        ready = len(run["ready"])
    return jsonify({"ready": ready, "expected": count,
                    "open": ready >= count})


@app.post("/island-runs/<run_id>/results")
def island_result(run_id):
    """One island reporting in. The body carries both the island's payload and
    the cell context, so no separate registration call is needed and islands
    may report in any order.

    Idempotent per (run_id, island): a StatefulSet pod that restarts and
    replays a run cannot corrupt a completed one.
    """
    import config as project_config
    from services.island_results import aggregate_island_run, cell_label

    payload = request.get_json(force=True)
    for key in ("island", "island_count", "population_size", "peak_count",
                "run_index", "loop_start", "loop_end", "row"):
        if key not in payload:
            return jsonify({"error": f"missing field: {key}"}), 400

    count = int(payload["island_count"])
    npop = int(payload["population_size"])
    peaks = int(payload["peak_count"])
    run_index = int(payload["run_index"])
    max_generations = int(payload.get("max_generations",
                                      payload["row"]["max_generations"]))

    with _lock:
        run = _island_runs.setdefault(run_id, {
            "expected": count, "islands": {}, "status": "pending",
            "ready": set()})
        if run["status"] == "complete":
            return jsonify({"status": "complete", "duplicate": True,
                            "received": len(run["islands"]),
                            "expected": run["expected"]})
        if payload["island"] in run["islands"]:
            return jsonify({"status": run["status"], "duplicate": True,
                            "received": len(run["islands"]),
                            "expected": run["expected"]})
        run["islands"][payload["island"]] = payload

        if len(run["islands"]) < run["expected"]:
            return jsonify({"status": "pending",
                            "received": len(run["islands"]),
                            "expected": run["expected"]}), 202

        peak_seed, _ = project_config.derive_seeds(npop, peaks, run_index)
        run_row, per_island_conv = aggregate_island_run(
            list(run["islands"].values()), npop, peaks, count, run_index,
            peak_seed, max_generations)

        label = cell_label(npop, peaks, count)
        cell = _island_cells.setdefault(label, {
            "rows": {}, "conv": {}, "islands": {}, "island_count": count})
        cell["rows"][run_index] = run_row
        cell["conv"][run_index] = per_island_conv
        cell["islands"][run_index] = _island_detail(run["islands"])
        _persist_cell(label, cell)

        run.update(status="complete", run_row=run_row, label=label)

    return jsonify({"status": "complete", "received": run["expected"],
                    "expected": run["expected"], "run_row": run_row})


@app.get("/island-runs/<run_id>")
def island_run_status(run_id):
    """Also the islands' inter-run barrier: they poll this until complete."""
    with _lock:
        run = _island_runs.get(run_id)
        if run is None:
            return jsonify({"status": "unknown", "received": 0}), 404
        out = {"status": run["status"], "received": len(run["islands"]),
               "expected": run["expected"],
               "ready": len(run.get("ready", ())),
               "islands": sorted(run["islands"])}
        if "run_row" in run:
            out["run_row"] = run["run_row"]
    return jsonify(out)


@app.get("/island-cells")
def island_cells():
    """Cells accumulated so far, for collecting results after a campaign."""
    with _lock:
        return jsonify({
            "output_dir": str(ISLAND_OUTPUT_DIR),
            "cells": {label: {"island_count": c["island_count"],
                              "runs": sorted(c["rows"])}
                      for label, c in _island_cells.items()},
        })


@app.get("/health")
def health():
    return jsonify({"status": "ok", "worker_url": WORKER_URL})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Orchestrator service.")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    app.run(host="0.0.0.0", port=args.port)
