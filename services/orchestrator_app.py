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
    callback = spec.get("self_url", "http://localhost:8080") + "/metrics"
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


@app.post("/metrics")
def metrics():
    """Streamed per-generation metrics from workers, kept for live status."""
    payload = request.get_json(silent=True) or {}
    with _lock:
        for exp in _experiments.values():
            if exp["status"] == "running":
                exp["metrics_stream"].append(payload)
                break
    return jsonify({"ok": True})


@app.get("/health")
def health():
    return jsonify({"status": "ok", "worker_url": WORKER_URL})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Orchestrator service.")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    app.run(host="0.0.0.0", port=args.port)
