"""Monolithic GA engine (Phase 1): generational replacement with elitism,
single process. The baseline that Phases 2 and 3 extend."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from .fitness import FitnessFunction
from .individual import Individual, Population
from .instrumentation import RunInstrumentation, RunResult
from .operators import Crossover, Mutation, Selection, Termination


@dataclass
class EngineConfig:
    population_size: int
    elitism: int
    selection: Selection
    crossover: Crossover
    mutation: Mutation
    termination: Termination


class MonolithicGA:
    def __init__(self, fitness: FitnessFunction, config: EngineConfig):
        self.fitness = fitness
        self.cfg = config
        self.on_generation = None
        self.migration = None
        self.external_stop = None

    # Population helpers
    def _initialise(self, rng) -> Population:
        members = [
            Individual(genome=self.fitness.random_genome(rng))
            for _ in range(self.cfg.population_size)
        ]
        return Population(members)

    def _evaluate(self, individuals, instr: RunInstrumentation) -> None:
        """Evaluate individuals lacking a fitness, one chromosome at a time."""
        pending = [ind for ind in individuals if not ind.evaluated]
        for ind in pending:
            ind.fitness = self.fitness.evaluate(ind.genome)
        instr.count_evaluations(len(pending))

    def _optimum_reached(self, best_fitness: float) -> bool:
        opt = getattr(self.fitness, "optimum", None)
        if opt is None:
            return False
        return self.fitness.is_better(best_fitness, opt) or best_fitness == opt

    # Main loop
    def run(self, *, run_index: int, peak_seed: int, worker_seed: int,
            configuration: str = "monolithic") -> RunResult:
        rng = np.random.default_rng(worker_seed)
        cfg, fit = self.cfg, self.fitness
        instr = RunInstrumentation(
            configuration=configuration,
            problem=fit.name,
            run_index=run_index,
            peak_seed=peak_seed,
            worker_seed=worker_seed,
            population_size=cfg.population_size,
            chromosome_length=getattr(fit, "length", -1),
            peak_count=getattr(fit, "peak_count", -1),
            max_generations=cfg.termination.max_generations,
        )

        # Initialisation is outside the timed window.
        population = self._initialise(rng)

        instr.start()
        self._evaluate(population.members, instr)

        generation = 0
        best = population.best(fit.maximize)
        instr.record_generation(
            generation, best.fitness,
            float(population.fitnesses().mean()),
            self._optimum_reached(best.fitness),
        )
        if self.on_generation is not None:
            self.on_generation(instr._records[-1])

        while not cfg.termination.should_stop(generation, best.fitness, fit.maximize):
            if self.external_stop is not None and self.external_stop():
                break
            generation += 1

            ordered = sorted(
                population.members, key=lambda i: i.fitness, reverse=fit.maximize
            )
            elites = [e.copy() for e in ordered[: cfg.elitism]]

            offspring: list[Individual] = []
            n_offspring = cfg.population_size - cfg.elitism
            while len(offspring) < n_offspring:
                p1, p2 = cfg.selection.select(population, 2, fit.maximize, rng)
                c1, c2 = cfg.crossover.cross(p1, p2, rng)
                offspring.append(cfg.mutation.mutate(c1, rng))
                if len(offspring) < n_offspring:
                    offspring.append(cfg.mutation.mutate(c2, rng))

            self._evaluate(offspring, instr)
            population = Population(elites + offspring)

            if self.migration is not None:
                population = self.migration.apply(
                    generation, population, rng, fit.maximize)

            best = population.best(fit.maximize)
            instr.record_generation(
                generation, best.fitness,
                float(population.fitnesses().mean()),
                self._optimum_reached(best.fitness),
            )
            if self.on_generation is not None:
                self.on_generation(instr._records[-1])

        return instr.finish(best.fitness, generation)
