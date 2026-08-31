"""Island engine: WorkerGA plus periodic migration and a shared global-stop
signal. One island per OS process."""

from __future__ import annotations

from ga.instrumentation import RunResult

from .fitness_client import FitnessClient
from .migration import MigrationPolicy
from .worker import WorkerGA


class IslandGA(WorkerGA):
    """One island: WorkerGA + migration + global-optimum stop.
    optimum_event is shared across islands: set on reaching the optimum,
    polled every generation.
    """

    def __init__(self, client: FitnessClient, config,
                 migration: MigrationPolicy | None = None,
                 optimum_event=None, on_generation=None):
        super().__init__(client, config, on_generation=None)
        self.migration = migration
        self._optimum_event = optimum_event
        self._user_hook = on_generation

        if optimum_event is not None:
            self.external_stop = optimum_event.is_set

        def _hook(record):
            if (self._optimum_event is not None
                    and record.best_fitness >= self.fitness.optimum):
                self._optimum_event.set()
            if self._user_hook is not None:
                self._user_hook(record)

        self.on_generation = _hook

    def run(self, *, run_index: int, peak_seed: int, worker_seed: int,
            configuration: str = "island") -> RunResult:
        result = super().run(run_index=run_index, peak_seed=peak_seed,
                             worker_seed=worker_seed,
                             configuration=configuration)
        if self.migration is not None:
            result.migration_overhead_total_s = self.migration.overhead_total_s
        return result
