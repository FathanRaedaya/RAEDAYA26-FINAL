"""Core population data structures: Individual (genome + cached fitness)
and Population (ordered collection). For all three phases."""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np


@dataclass
class Individual:
    """Candidate solution and its (lazily assigned) fitness."""

    genome: np.ndarray
    fitness: float | None = None

    @property
    def evaluated(self) -> bool:
        return self.fitness is not None

    def copy(self) -> "Individual":
        return Individual(genome=self.genome.copy(), fitness=self.fitness)


@dataclass
class Population:
    """Ordered collection of individuals."""

    members: list[Individual] = field(default_factory=list)

    def __len__(self) -> int:
        return len(self.members)

    def __iter__(self):
        return iter(self.members)

    def __getitem__(self, idx: int) -> Individual:
        return self.members[idx]

    def best(self, maximize: bool) -> Individual:
        """Return the fittest individual. Assumes all members are evaluated."""
        key = (lambda ind: ind.fitness)
        return max(self.members, key=key) if maximize else min(self.members, key=key)

    def fitnesses(self) -> np.ndarray:
        return np.array([ind.fitness for ind in self.members], dtype=float)
