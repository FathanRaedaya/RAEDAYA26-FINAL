"""OneMax: count of 1-bits. Self-test problem only; not used in experiments."""

from __future__ import annotations

import numpy as np

from ga.fitness import FitnessFunction


class OneMax(FitnessFunction):
    maximize = True

    def __init__(self, length: int = 100):
        self.length = length
        self.name = f"OneMax(L={length})"
        self.optimum = float(length)

    def random_genome(self, rng):
        return rng.integers(0, 2, size=self.length, dtype=np.int8)

    def evaluate(self, genome):
        return float(np.count_nonzero(genome))
