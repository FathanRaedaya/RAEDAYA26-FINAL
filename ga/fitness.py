"""Fitness function interface. Every benchmark problem plugs in behind this and
every architecture evaluates genomes through it unchanged."""

from __future__ import annotations

from abc import ABC, abstractmethod

import numpy as np


class FitnessFunction(ABC):
    """A pluggable, stateless objective function over a single genome."""

    # Identifier used in result tables.
    name: str = "unnamed"

    # True if higher fitness is better.
    maximize: bool = True

    @abstractmethod
    def random_genome(self, rng: np.random.Generator) -> np.ndarray:
        """Return one valid random genome for this problem."""

    @abstractmethod
    def evaluate(self, genome: np.ndarray) -> float:
        """Return the scalar fitness of one genome. Must be pure."""

    def is_better(self, a: float, b: float) -> bool:
        """True if fitness a is strictly better than b."""
        return a > b if self.maximize else a < b
