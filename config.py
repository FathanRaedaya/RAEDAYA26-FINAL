"""Experimental parameters, cells, and seeding."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ga import (
    BitFlipMutation,
    EngineConfig,
    Termination,
    TournamentSelection,
    TwoPointCrossover,
)
from problems import PPeaks

#  Fixed GA parameters
CHROMOSOME_LENGTH = 256     # N
MAX_GENERATIONS = 500       # G
CROSSOVER_RATE = 0.9        # pc
MUTATION_RATE = 1.0 / CHROMOSOME_LENGTH   # pm = 1/L
TOURNAMENT_K = 2            # k
ELITE_SIZE = 1
N_RUNS = 30                 # independent runs per cell
OPTIMUM = 1.0

MASTER_SEED = 20260101

#  Island Model parameters
MIGRATION_INTERVAL = 10     # dg
MIGRATION_SIZE = 5          # m
E1_ISLAND_COUNT = 4         # island count for the E1 comparison
E3_ISLAND_COUNTS = (2, 4, 8, 16)  # island-count sweep (E3)


@dataclass(frozen=True)
class Cell:
    """One experimental cell: a population size and peak count to run N_RUNS at."""

    population_size: int
    peak_count: int

    @property
    def label(self) -> str:
        return f"npop{self.population_size}_P{self.peak_count}"


def monolith_cells() -> list[Cell]:
    """E1 population sweep at P=100, plus E2 peak-sweep extras at Npop=500.
    The (500, 100) cell is shared between E1 and E2, giving the P sweep
    P in {100, 200, 1000} for the crossover regression."""
    e1 = [Cell(npop, 100) for npop in (100, 250, 500, 1000)]    # E1 population sweep
    e2_extra = [Cell(500, 200), Cell(500, 1000)]                # E2 peak sweep
    return e1 + e2_extra


def derive_seeds(population_size: int, peak_count: int, run_index: int) -> tuple[int, int]:
    """Return (peak_seed, worker_seed) for a cell+run, reproducible from MASTER_SEED."""
    ss = np.random.SeedSequence(
        entropy=MASTER_SEED, spawn_key=(population_size, peak_count, run_index)
    )
    peak_ss, worker_ss = ss.spawn(2)
    return int(peak_ss.generate_state(1)[0]), int(worker_ss.generate_state(1)[0])


def build_fitness(cell: Cell, peak_seed: int) -> PPeaks:
    return PPeaks(length=CHROMOSOME_LENGTH, peaks=cell.peak_count, peak_seed=peak_seed)


def build_engine(cell: Cell, max_generations: int | None = None) -> EngineConfig:
    return EngineConfig(
        population_size=cell.population_size,
        elitism=ELITE_SIZE,
        selection=TournamentSelection(k=TOURNAMENT_K),
        crossover=TwoPointCrossover(rate=CROSSOVER_RATE),
        mutation=BitFlipMutation(rate=MUTATION_RATE),
        termination=Termination(
            max_generations=max_generations or MAX_GENERATIONS,
            target_fitness=OPTIMUM,
        ),
    )


def derive_island_worker_seed(population_size: int, peak_count: int,
                              run_index: int, island_index: int) -> int:
    """Return the worker seed for one island of a cell+run. The peak seed
    stays shared, so every island solves the same instance."""
    ss = np.random.SeedSequence(
        entropy=MASTER_SEED,
        spawn_key=(population_size, peak_count, run_index, 100 + island_index),
    )
    return int(ss.generate_state(1)[0])


def island_cells() -> list[tuple["Cell", int]]:
    """E1 at I=4 across the population sweep, plus the E3 island-count sweep
    at Npop=500, P=100. Returns (cell, island_count) pairs; the
    (500, 100, I=4) cell is shared between E1 and E3."""
    e1 = [(Cell(npop, 100), E1_ISLAND_COUNT) for npop in (100, 250, 500, 1000)]
    e3 = [(Cell(500, 100), i) for i in E3_ISLAND_COUNTS if i != E1_ISLAND_COUNT]
    return e1 + e3
