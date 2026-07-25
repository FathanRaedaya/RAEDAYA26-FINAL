"""P-PEAKS benchmark: fitness is the normalised Hamming similarity to the
nearest of P random peaks; f(x) = 1.0 when x matches a peak exactly."""

from __future__ import annotations

import numpy as np

from ga.fitness import FitnessFunction


class PPeaks(FitnessFunction):
    maximize = True

    def __init__(self, length: int = 256, peaks: int = 100, peak_seed: int = 0):
        if peaks < 1:
            raise ValueError("peak count must be >= 1")
        self.length = length
        self.peak_count = peaks
        self.peak_seed = peak_seed
        self.name = f"P-PEAKS(N={length},P={peaks})"
        self.optimum = 1.0
        # The peaks define the problem instance, fixed by peak_seed.
        peak_rng = np.random.default_rng(peak_seed)
        self.peaks = peak_rng.integers(0, 2, size=(peaks, length), dtype=np.int8)

    def random_genome(self, rng):
        return rng.integers(0, 2, size=self.length, dtype=np.int8)

    def evaluate(self, genome):
        matches = np.count_nonzero(self.peaks == genome, axis=1)
        return float(matches.max()) / self.length
