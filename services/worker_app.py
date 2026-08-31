"""GA Worker service: REST endpoint that executes runs for the Orchestrator.
Fitness backend selected via FITNESS_BACKEND (grpc | inprocess).
Run:  python -m services.worker_app --port 8081
"""

from __future__ import annotations

import argparse
import os
import threading
from dataclasses import asdict

from flask import Flask, jsonify, request

import config as project_config
from ga import (BitFlipMutation, EngineConfig, Termination,
                TournamentSelection, TwoPointCrossover)

from services.fitness_client import InProcessFitnessClient
from services.worker import WorkerGA

app = Flask(__name__)


_VALID_BACKENDS = ("grpc", "inprocess")


def _check_backend_env() -> str:
    """Validate FITNESS_BACKEND rather than silently defaulting to
    in-process on an unset, misspelled, or wrong-case value."""
    backend = os.environ.get("FITNESS_BACKEND", "inprocess")
    if backend not in _VALID_BACKENDS:
        raise SystemExit(
            f"FITNESS_BACKEND={backend!r} is not valid; must be 'grpc' or "
            f"'inprocess' (unset defaults to 'inprocess'). Refusing to "
            f"start rather than silently falling back to in-process fitness."
        )
    return backend


def _build_client(length: int, peak_count: int, peak_seed: int):
    backend = _check_backend_env()
    if backend == "grpc":
        from services.fitness_client import GrpcFitnessClient
        target = os.environ.get("FITNESS_TARGET", "fitness-service:50051")
        return GrpcFitnessClient(target, length, peak_count, peak_seed)
    return InProcessFitnessClient(length, peak_count, peak_seed)


def _build_engine(cfg: dict) -> EngineConfig:
    """Engine from the run config"""
    return EngineConfig(
        population_size=cfg["population_size"],
        elitism=cfg.get("elite_size", project_config.ELITE_SIZE),
        selection=TournamentSelection(k=cfg.get("tournament_k", project_config.TOURNAMENT_K)),
        crossover=TwoPointCrossover(rate=cfg.get("crossover_rate", project_config.CROSSOVER_RATE)),
        mutation=BitFlipMutation(rate=cfg.get("mutation_rate")),  # None -> 1/L
        termination=Termination(
            max_generations=cfg.get("max_generations", project_config.MAX_GENERATIONS),
            target_fitness=project_config.OPTIMUM,
        ),
    )


def _make_streamer(callback_url: str, interval: int, run_index: int):
    """Non-blocking metric streamer bound to the engine's per-generation hook."""
    def stream(record):
        if record.generation % interval != 0:
            return
        payload = {
            "run_index": run_index,
            "generation": record.generation,
            "best_fitness": record.best_fitness,
            "mean_fitness": record.mean_fitness,
            "elapsed_s": record.elapsed_s,
        }
        def _post():
            try:
                import requests
                requests.post(callback_url, json=payload, timeout=2)
            except Exception:
                pass
        threading.Thread(target=_post, daemon=True).start()
    return stream


@app.post("/run")
def run():
    """Execute one GA run and return the results object. Seeds are derived
    exactly as in the monolith, so trajectories are comparable."""
    cfg = request.get_json(force=True)
    length = cfg.get("chromosome_length", project_config.CHROMOSOME_LENGTH)
    peak_seed, worker_seed = project_config.derive_seeds(
        cfg["population_size"], cfg["peak_count"], cfg["run_index"]
    )

    client = _build_client(length, cfg["peak_count"], peak_seed)
    on_generation = None
    if cfg.get("metrics_callback"):
        on_generation = _make_streamer(
            cfg["metrics_callback"], int(cfg.get("metrics_interval", 10)),
            cfg["run_index"],
        )

    ga = WorkerGA(client, _build_engine(cfg), on_generation=on_generation)
    result = ga.run(run_index=cfg["run_index"], peak_seed=peak_seed,
                    worker_seed=worker_seed, configuration="microservices")
    client.close()

    payload = result.summary_dict()
    payload["convergence"] = [asdict(g) for g in result.convergence]
    return jsonify(payload)


@app.get("/health")
def health():
    return jsonify({"status": "ok",
                    "backend": os.environ.get("FITNESS_BACKEND", "inprocess")})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GA Worker service.")
    parser.add_argument("--port", type=int, default=8081)
    args = parser.parse_args()
    _check_backend_env()
    app.run(host="0.0.0.0", port=args.port)
