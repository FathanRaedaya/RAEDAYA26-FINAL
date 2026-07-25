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
MUTATION_RATE = 1.0 / 256   # pm = 1/L  (default 1/L is used directly)
TOURNAMENT_K = 2            # k
ELITE_SIZE = 1
N_RUNS = 30                 # independent runs per cell
OPTIMUM = 1.0

MASTER_SEED = 20260101


@dataclass(frozen=True)
class Cell:
    """One experimental cell: a population size and peak count to run N_RUNS at."""

    population_size: int
    peak_count: int

    @property
    def label(self) -> str:
        return f"npop{self.population_size}_P{self.peak_count}"


def monolith_cells() -> list[Cell]:
    """E1 population sweep at P=1000, plus E2 peak-sweep extras at Npop=500.
    The (500, 1000) cell is shared between E1 and E2. Peak-sweep values were
    calibrated so the sweep crosses the communication/compute regimes (H3)."""
    e1 = [Cell(npop, 1000) for npop in (100, 250, 500, 1000)]   # H1, H2
    e2_extra = [Cell(500, 5000), Cell(500, 20000)]              # H3 (P sweep)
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
        mutation=BitFlipMutation(),  
        termination=Termination(
            max_generations=max_generations or MAX_GENERATIONS,
            target_fitness=OPTIMUM,
        ),
    )
