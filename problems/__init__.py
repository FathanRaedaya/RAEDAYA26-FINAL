"""Benchmark problem plugins, each implementing the FitnessFunction interface.

P-PEAKS is the experimental benchmark (Section 3.3.2). OneMax is a self-test
problem only, not used in any experiment.
"""

from .onemax import OneMax
from .ppeaks import PPeaks

__all__ = ["PPeaks", "OneMax"]
