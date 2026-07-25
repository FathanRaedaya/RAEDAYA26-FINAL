"""GA Worker engine: MonolithicGA with only _evaluate overridden, so under
identical seeds the trajectories match the monolith exactly."""

from __future__ import annotations

import numpy as np

from ga.engine import MonolithicGA
from ga.instrumentation import RunInstrumentation, RunResult

from .fitness_client import FitnessClient


class WorkerGA(MonolithicGA):
    """MonolithicGA with fitness evaluation delegated to a FitnessClient."""

    def __init__(self, client: FitnessClient, config, on_generation=None):
        super().__init__(fitness=ClientDescriptor(client), config=config)
        self.client = client
        self.on_generation = on_generation

    def _evaluate(self, individuals, instr: RunInstrumentation) -> None:
        pending = [ind for ind in individuals if not ind.evaluated]
        for ind in pending:
            ind.fitness = self.client.evaluate(ind.genome)
        instr.count_evaluations(len(pending))

    def run(self, *, run_index: int, peak_seed: int, worker_seed: int,
            configuration: str = "microservices") -> RunResult:
        self.client.reset()
        result = super().run(
            run_index=run_index, peak_seed=peak_seed,
            worker_seed=worker_seed, configuration=configuration,
        )
        mean_ms, max_ms = self.client.latency_stats()
        result.grpc_latency_mean_ms = mean_ms
        result.grpc_latency_max_ms = max_ms
        return result


class ClientDescriptor:
    """Fitness metadata (name, direction, optimum, genome factory) for the engine"""

    maximize = True
    optimum = 1.0

    def __init__(self, client: FitnessClient):
        self.length = getattr(client, "_length", -1)
        self.peak_count = getattr(client, "_peak_count",
                                  getattr(getattr(client, "_fitness", None),
                                          "peak_count", -1))
        self.name = f"P-PEAKS(N={self.length},P={self.peak_count})"

    def is_better(self, a: float, b: float) -> bool:
        return a > b

    def random_genome(self, rng):
        return rng.integers(0, 2, size=self.length, dtype=np.int8)
