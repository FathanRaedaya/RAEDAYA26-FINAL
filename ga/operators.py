"""Genetic operators: tournament selection, two-point crossover, bit-flip
mutation, and termination. For all three phases."""

from __future__ import annotations

from abc import ABC, abstractmethod

import numpy as np

from .individual import Individual, Population


class Selection(ABC):
    @abstractmethod
    def select(
        self, population: Population, n: int, maximize: bool, rng: np.random.Generator
    ) -> list[Individual]:
        """Select ``n`` parents from the population."""


class TournamentSelection(Selection):
    """k-way tournament: pick k at random, keep the fittest."""

    def __init__(self, k: int = 2):
        if k < 1:
            raise ValueError("tournament size must be >= 1")
        self.k = k

    def select(self, population, n, maximize, rng):
        members = population.members
        size = len(members)
        chosen: list[Individual] = []
        for _ in range(n):
            idx = rng.integers(0, size, size=self.k)
            contenders = [members[i] for i in idx]
            winner = (max if maximize else min)(contenders, key=lambda ind: ind.fitness)
            chosen.append(winner)
        return chosen


class Crossover(ABC):
    def __init__(self, rate: float = 0.9):
        self.rate = rate

    @abstractmethod
    def _combine(
        self, p1: np.ndarray, p2: np.ndarray, rng: np.random.Generator
    ) -> tuple[np.ndarray, np.ndarray]:
        ...

    def cross(self, p1: Individual, p2: Individual, rng) -> tuple[Individual, Individual]:
        if rng.random() > self.rate:
            return p1.copy(), p2.copy()
        g1, g2 = self._combine(p1.genome, p2.genome, rng)
        return Individual(genome=g1), Individual(genome=g2)


class TwoPointCrossover(Crossover):
    """Exchange the segment between two uniformly chosen cut points."""

    def _combine(self, p1, p2, rng):
        length = len(p1)
        if length < 2:
            return p1.copy(), p2.copy()
        a, b = np.sort(rng.choice(length + 1, size=2, replace=False))
        c1, c2 = p1.copy(), p2.copy()
        c1[a:b], c2[a:b] = p2[a:b].copy(), p1[a:b].copy()
        return c1, c2


class Mutation(ABC):
    @abstractmethod
    def mutate(self, ind: Individual, rng: np.random.Generator) -> Individual:
        ...


class BitFlipMutation(Mutation):
    """Flip each bit independently with probability rate (default 1/L)."""

    def __init__(self, rate: float | None = None):
        self.rate = rate

    def mutate(self, ind, rng):
        g = ind.genome
        p = self.rate if self.rate is not None else 1.0 / len(g)
        mask = rng.random(len(g)) < p
        g = g.copy()
        g[mask] = 1 - g[mask]
        return Individual(genome=g)


class Termination:
    """Stop on the generation budget G or on reaching the global optimum (1.0)."""

    def __init__(self, max_generations: int, target_fitness: float | None = None):
        self.max_generations = max_generations
        self.target_fitness = target_fitness

    def should_stop(self, generation: int, best_fitness: float, maximize: bool) -> bool:
        if generation >= self.max_generations:
            return True
        if self.target_fitness is not None:
            if maximize and best_fitness >= self.target_fitness:
                return True
            if not maximize and best_fitness <= self.target_fitness:
                return True
        return False
