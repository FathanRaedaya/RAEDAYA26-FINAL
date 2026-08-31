"""Statistical analysis of experiment results.

Loads the per-run JSON files written by every architecture and produces the
statistical comparisons:

  * Mann-Whitney U test for pairwise configuration comparisons (non-parametric,
    no normality assumption).
  * Bonferroni correction across the three pairwise tests per cell
    (alpha' = 0.05 / 3 ~= 0.017).
  * Vargha-Delaney A12 effect size, with large/medium/small interpretation.
  * Crossover-point regression: fits execution time vs peak count P per
    configuration and solves for the intersection.

The script is metric-agnostic for the pairwise tests: it compares any numeric
per-run field (default: wall_time_s and final_best_fitness). It reads the same
shared-schema `*_runs.json` files the monolith and microservices already emit,
so no change to the emitting code is required.

Usage:
    python analyse.py --results results
    python analyse.py --results results --metric wall_time_s
    python analyse.py --results results --crossover      # crossover regression only
"""

from __future__ import annotations

import argparse
import glob
import json
import os
from dataclasses import dataclass
from itertools import combinations

import numpy as np
from scipy.stats import mannwhitneyu

ALPHA = 0.05
# Vargha-Delaney magnitude thresholds (distance from 0.5, doubled).
A12_LARGE, A12_MEDIUM, A12_SMALL = 0.71, 0.64, 0.56


# --------------------------------------------------------------------------- #
#  Loading
# --------------------------------------------------------------------------- #
@dataclass
class Cell:
    """All runs for one (configuration, population_size, peak_count) condition."""

    configuration: str
    population_size: int
    peak_count: int
    rows: list[dict]

    @property
    def key(self) -> tuple[int, int]:
        return (self.population_size, self.peak_count)

    def values(self, metric: str) -> np.ndarray:
        return np.array([r[metric] for r in self.rows if r.get(metric) is not None],
                        dtype=float)


def load_cells(results_dir: str) -> list[Cell]:
    cells: list[Cell] = []
    for path in sorted(glob.glob(os.path.join(results_dir, "*_runs.json"))):
        rows = json.load(open(path))
        if not rows:
            continue
        r0 = rows[0]
        cells.append(Cell(r0["configuration"], r0["population_size"],
                          r0["peak_count"], rows))
    return cells


def dedupe_cells(cells: list[Cell]) -> list[Cell]:
    """Collapse cells that share a (configuration, population, peak) key.

    A well-formed results dir has at most one file per key. Duplicates mean
    stray or misnamed files; keep the one with the most runs and warn rather
    than compare like-for-like. Applied once, before any analysis, so the
    pairwise tests and the crossover regression see the same set of cells.
    """
    seen: dict[tuple[str, int, int], Cell] = {}
    for c in cells:
        k = (c.configuration, c.population_size, c.peak_count)
        if k in seen:
            print(f"  WARNING: duplicate cell {k} "
                  f"({len(seen[k].rows)} vs {len(c.rows)} runs) -- keeping the larger")
            if len(c.rows) > len(seen[k].rows):
                seen[k] = c
        else:
            seen[k] = c
    return list(seen.values())


# --------------------------------------------------------------------------- #
#  Effect size
# --------------------------------------------------------------------------- #
def vargha_delaney_a12(a: np.ndarray, b: np.ndarray) -> float:
    """P(random a > random b) + 0.5 P(tie). 0.5 = no effect."""
    m, n = len(a), len(b)
    if m == 0 or n == 0:
        return float("nan")
    greater = sum((x > b).sum() for x in a)
    ties = sum((x == b).sum() for x in a)
    return (greater + 0.5 * ties) / (m * n)


def a12_magnitude(a12: float) -> str:
    d = abs(a12 - 0.5) * 2  # 0..1 scaled distance
    if d >= (A12_LARGE - 0.5) * 2:
        return "large"
    if d >= (A12_MEDIUM - 0.5) * 2:
        return "medium"
    if d >= (A12_SMALL - 0.5) * 2:
        return "small"
    return "negligible"


# --------------------------------------------------------------------------- #
#  Pairwise comparison
# --------------------------------------------------------------------------- #
def pairwise(cells: list[Cell], metric: str) -> None:
    """Mann-Whitney U + Bonferroni + A12 for every configuration pair within
    each (population, peak) cell that has 2+ configurations. Expects cells
    already passed through dedupe_cells()."""
    # Group cells by (population, peak); within a group, compare configurations.
    groups: dict[tuple[int, int], list[Cell]] = {}
    for c in cells:
        groups.setdefault(c.key, []).append(c)

    print(f"\n{'='*72}\nPairwise comparison on '{metric}'  "
          f"(Mann-Whitney U, Bonferroni-corrected)\n{'='*72}")

    any_multi = False
    for (npop, peak), group in sorted(groups.items()):
        if len(group) < 2:
            continue
        any_multi = True
        m = len(list(combinations(group, 2)))
        alpha_adj = ALPHA / m
        print(f"\nCell Npop={npop}, P={peak}   "
              f"({len(group)} configs, {m} pairwise tests, alpha'={alpha_adj:.4f})")
        for ca, cb in combinations(group, 2):
            a, b = ca.values(metric), cb.values(metric)
            if len(a) < 2 or len(b) < 2:
                print(f"  {ca.configuration} vs {cb.configuration}: insufficient data")
                continue
            # Identical/zero-variance samples (e.g. every run hit fitness 1.0 in
            # both configs): scipy's tie-handling for this case varies by
            # version (some return p=1.0, older ones return nan with a
            # RuntimeWarning). Detect it explicitly so the output is correct
            # and version-independent rather than trusting scipy's edge case.
            if np.array_equal(np.sort(a), np.sort(b)):
                print(f"  {ca.configuration:>13} vs {cb.configuration:<13} "
                      f"samples IDENTICAL (no difference)  A12=0.500  "
                      f"median {np.median(a):.4g}")
                continue
            try:
                _, p = mannwhitneyu(a, b, alternative="two-sided")
            except ValueError:
                p = 1.0
            if np.isnan(p):
                p = 1.0  # scipy fallback for degenerate ties it can't rank
            a12 = vargha_delaney_a12(a, b)
            sig = "SIGNIFICANT" if p < alpha_adj else "n.s."
            mag = a12_magnitude(a12)
            print(f"  {ca.configuration:>13} vs {cb.configuration:<13} "
                  f"p={p:.4g} [{sig:>11}]  "
                  f"A12={a12:.3f} ({mag})  "
                  f"medians {np.median(a):.4g} / {np.median(b):.4g}")

    if not any_multi:
        print("\n  Only one configuration present -- pairwise tests need 2+.")
        print("  (Run the microservices campaign, then re-run this.)")


# --------------------------------------------------------------------------- #
#  Crossover-point regression
# --------------------------------------------------------------------------- #
def crossover(cells: list[Cell], metric: str = "wall_time_s") -> None:
    """Fit metric vs peak_count per configuration (at fixed population) and
    solve for pairwise line intersections."""
    print(f"\n{'='*72}\nCrossover-point regression on '{metric}' vs P"
          f"\n{'='*72}")

    # Group by (configuration, population); one mean per distinct peak count.
    by_config: dict[tuple[str, int], dict[int, float]] = {}
    for c in cells:
        vals = c.values(metric)
        if len(vals):
            d = by_config.setdefault((c.configuration, c.population_size), {})
            # Unique per (configuration, population, peak) after dedupe_cells().
            d[c.peak_count] = float(np.median(vals))

    ranges: dict[tuple[str, int], tuple[float, float]] = {}
    fits: dict[tuple[str, int], tuple[float, float]] = {}
    for (config, npop), pmap in by_config.items():
        pts = sorted(pmap.items())
        if len(pts) < 2:  # need >=2 DISTINCT peak counts to fit a line
            continue
        xs = np.array([p for p, _ in pts], dtype=float)
        ys = np.array([v for _, v in pts], dtype=float)
        slope, intercept = np.polyfit(xs, ys, 1)
        fits[(config, npop)] = (slope, intercept)
        ranges[(config, npop)] = (float(xs.min()), float(xs.max()))
        print(f"\n  {config} (Npop={npop}): {metric} ~= "
              f"{slope:.6g} * P + {intercept:.4g}   "
              f"over P in {sorted(int(x) for x in xs)}")

    # Intersect fitted lines for config pairs at the same population.
    pops = {npop for _, npop in fits}
    printed = False
    for npop in sorted(pops):
        configs = [(cfg, s, i) for (cfg, n), (s, i) in fits.items() if n == npop]
        for (ca, sa, ia), (cb, sb, ib) in combinations(configs, 2):
            if abs(sa - sb) < 1e-12:
                continue
            p_star = (ib - ia) / (sa - sb)
            printed = True
            lo_a, hi_a = ranges[(ca, npop)]
            lo_b, hi_b = ranges[(cb, npop)]
            lo, hi = max(lo_a, lo_b), min(hi_a, hi_b)
            if p_star <= 0:
                note = "extrapolated (negative)"
            elif lo <= p_star <= hi:
                note = f"within the fitted range P in [{lo:.0f}, {hi:.0f}]"
            else:
                note = f"extrapolated beyond the fitted range P in [{lo:.0f}, {hi:.0f}]"
            print(f"\n  Crossover {ca} x {cb} (Npop={npop}): P* = {p_star:.1f}  [{note}]")

    if not fits:
        print("\n  Need >=2 peak counts per configuration to fit. Only the "
              "monolith E2 sweep is present so far; add microservices E2 to "
              "locate the crossover.")
    elif not printed:
        print("\n  Only one configuration has a peak sweep -- add a second "
              "configuration's E2 cells to compute an intersection.")


# --------------------------------------------------------------------------- #
def main() -> None:
    ap = argparse.ArgumentParser(description="Experiment statistical analysis.")
    ap.add_argument("--results", default="results", help="directory of *_runs.json")
    ap.add_argument("--metric", default=None,
                    help="metric for pairwise tests (default: wall_time_s "
                         "and final_best_fitness)")
    ap.add_argument("--crossover", action="store_true",
                    help="run only the crossover regression")
    args = ap.parse_args()

    cells = dedupe_cells(load_cells(args.results))
    if not cells:
        print(f"No *_runs.json found in '{args.results}'.")
        return

    configs = sorted({c.configuration for c in cells})
    print(f"Loaded {len(cells)} cells across configurations: {configs}")
    for c in sorted(cells, key=lambda x: (x.configuration, x.population_size, x.peak_count)):
        print(f"  {c.configuration:>13}  Npop={c.population_size:<5} "
              f"P={c.peak_count:<6} runs={len(c.rows)}")

    if args.crossover:
        crossover(cells)
        return

    metrics = [args.metric] if args.metric else ["wall_time_s", "final_best_fitness"]
    for m in metrics:
        pairwise(cells, m)
    crossover(cells)


if __name__ == "__main__":
    main()