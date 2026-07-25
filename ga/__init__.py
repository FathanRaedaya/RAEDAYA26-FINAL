"""Genetic Algorithm core (Phase 0 abstractions + Phase 1 monolithic engine)."""

from .engine import EngineConfig, MonolithicGA
from .fitness import FitnessFunction
from .individual import Individual, Population
from .instrumentation import RunResult, aggregate
from .operators import (
    BitFlipMutation,
    Termination,
    TournamentSelection,
    TwoPointCrossover,
)

__all__ = [
    "EngineConfig",
    "MonolithicGA",
    "FitnessFunction",
    "Individual",
    "Population",
    "RunResult",
    "aggregate",
    "BitFlipMutation",
    "Termination",
    "TournamentSelection",
    "TwoPointCrossover",
]
