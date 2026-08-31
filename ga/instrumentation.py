"""Instrumentation and the RunResult schema."""

from __future__ import annotations

import platform
import time
from dataclasses import dataclass, field, asdict
from statistics import mean, pstdev

try:
    import resource
except ImportError:
    resource = None


def _peak_rss_mb() -> float:
    """Peak resident set size in MB. ru_maxrss is KB on Linux, bytes on macOS."""
    if resource is None:
        return 0.0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss / (1024 * 1024) if platform.system() == "Darwin" else rss / 1024


@dataclass
class GenerationRecord:
    generation: int
    best_fitness: float
    mean_fitness: float
    evaluations: int
    elapsed_s: float


@dataclass
class RunResult:
    """Metrics for a single run"""

    # configuration
    configuration: str            # "monolithic" | "microservices" | "island-I{count}"
    problem: str
    run_index: int
    peak_seed: int
    worker_seed: int
    population_size: int
    chromosome_length: int
    peak_count: int
    max_generations: int

    # primary metrics
    final_best_fitness: float
    optimum_reached: bool
    generations_to_optimum: int | None
    generations_run: int
    wall_time_s: float            # evolutionary loop only
    total_evaluations: int
    evaluation_throughput: float  # evaluations / wall_time_s

    # resource proxies (Prometheus per-pod is null off-cluster)
    cpu_time_s: float
    peak_rss_mb: float
    cpu_utilisation_pct: float | None = None
    memory_mb_prometheus: float | None = None

    # fields applicable only to distributed architectures (null here)
    grpc_latency_mean_ms: float | None = None
    grpc_latency_max_ms: float | None = None
    migration_overhead_total_s: float | None = None
    island_count: int | None = None

    # convergence trace 
    convergence: list[GenerationRecord] = field(default_factory=list)

    def summary_dict(self) -> dict:
        d = asdict(self)
        d.pop("convergence")
        return d


class RunInstrumentation:
    """Collects metrics over one run; the engine drives it generation by gen."""

    def __init__(self, *, configuration: str, problem: str, run_index: int,
                 peak_seed: int, worker_seed: int, population_size: int,
                 chromosome_length: int, peak_count: int, max_generations: int):
        self.meta = dict(
            configuration=configuration, problem=problem, run_index=run_index,
            peak_seed=peak_seed, worker_seed=worker_seed,
            population_size=population_size, chromosome_length=chromosome_length,
            peak_count=peak_count, max_generations=max_generations,
        )
        self._records: list[GenerationRecord] = []
        self._evaluations = 0
        self._optimum_reached = False
        self._generations_to_optimum: int | None = None
        self._wall_start = 0.0
        self._cpu_start = 0.0

    def start(self) -> None:
        """Begin the timed window. Called after initialisation, before gen 0."""
        self._wall_start = time.perf_counter()
        self._cpu_start = time.process_time()

    def count_evaluations(self, n: int) -> None:
        self._evaluations += n

    def record_generation(self, generation, best_fitness, mean_fitness,
                          optimum_reached: bool) -> None:
        self._records.append(
            GenerationRecord(
                generation=generation,
                best_fitness=best_fitness,
                mean_fitness=mean_fitness,
                evaluations=self._evaluations,
                elapsed_s=time.perf_counter() - self._wall_start,
            )
        )
        if optimum_reached and not self._optimum_reached:
            self._optimum_reached = True
            self._generations_to_optimum = generation

    def finish(self, final_best_fitness: float, generations_run: int) -> RunResult:
        wall = time.perf_counter() - self._wall_start
        cpu = time.process_time() - self._cpu_start
        throughput = self._evaluations / wall if wall > 0 else 0.0
        return RunResult(
            final_best_fitness=final_best_fitness,
            optimum_reached=self._optimum_reached,
            generations_to_optimum=self._generations_to_optimum,
            generations_run=generations_run,
            wall_time_s=wall,
            total_evaluations=self._evaluations,
            evaluation_throughput=throughput,
            cpu_time_s=cpu,
            peak_rss_mb=_peak_rss_mb(),
            convergence=self._records,
            **self.meta,
        )


def aggregate(results: list[RunResult]) -> dict:
    """Mean +/- population stdev of the headline metrics across runs."""

    def ms(values):
        values = list(values)
        return {"mean": mean(values), "std": pstdev(values) if len(values) > 1 else 0.0}

    reached = [r for r in results if r.optimum_reached]
    return {
        "configuration": results[0].configuration,
        "problem": results[0].problem,
        "population_size": results[0].population_size,
        "peak_count": results[0].peak_count,
        "runs": len(results),
        "final_best_fitness": ms(r.final_best_fitness for r in results),
        "wall_time_s": ms(r.wall_time_s for r in results),
        "cpu_time_s": ms(r.cpu_time_s for r in results),
        "peak_rss_mb": ms(r.peak_rss_mb for r in results),
        "evaluation_throughput": ms(r.evaluation_throughput for r in results),
        "total_evaluations": ms(r.total_evaluations for r in results),
        "optimum_success_rate": len(reached) / len(results),
        "generations_to_optimum": (
            ms(r.generations_to_optimum for r in reached) if reached else None
        ),
    }
