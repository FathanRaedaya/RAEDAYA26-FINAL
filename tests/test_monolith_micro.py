"""Test suite: Phase 1 correctness + Phase 2 equivalence.

Run from the repo root:  python tests/test_monolith_micro.py
Exit code 0 iff every check passes. No third-party test framework needed.

Checks:
  P1-1  P-PEAKS matches brute force; exact peak -> 1.0
  P1-2  two-point crossover conserves genes positionwise
  P1-3  crossover rate 0 -> parent copies
  P1-4  empirical mutation rate ~ 1/L
  P1-5  tournament (k=2) selection pressure
  P1-6  elitism: best fitness never regresses
  P1-7  evaluation count exact: Npop + (Npop-1)*G
  P1-8  reproducibility: same seed -> identical trace
  P2-1  chromosome codec round-trip (incl. non-byte-aligned lengths)
  P2-2  behavioural equivalence: monolith == worker trajectories (shared seeds)
  P2-3  latency captured by worker; null in monolith
"""
import sys
sys.path.insert(0, ".")

import numpy as np

import config
from ga import MonolithicGA, TournamentSelection, TwoPointCrossover, BitFlipMutation
from ga.individual import Individual, Population
from problems import PPeaks
from services.fitness_client import InProcessFitnessClient
from services.serialization import pack_chromosome, unpack_chromosome
from services.worker import WorkerGA

failures: list[str] = []
def check(name: str, ok: bool):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    if not ok:
        failures.append(name)

rng = np.random.default_rng(7)

# phase 1
pp = PPeaks(length=16, peaks=5, peak_seed=99)
ok = all(
    abs(pp.evaluate(x) - max(int(np.sum(x == p)) for p in pp.peaks) / 16) < 1e-12
    for x in (rng.integers(0, 2, 16, dtype=np.int8) for _ in range(200))
) and pp.evaluate(pp.peaks[2].copy()) == 1.0
check("P1-1 P-PEAKS vs brute force + optimum", ok)

xo = TwoPointCrossover(rate=1.0)
ok = True
for _ in range(500):
    a = rng.integers(0, 2, 32, dtype=np.int8); b = rng.integers(0, 2, 32, dtype=np.int8)
    c1, c2 = xo.cross(Individual(a.copy()), Individual(b.copy()), rng)
    if not np.array_equal(np.sort(np.stack([c1.genome, c2.genome]), axis=0),
                          np.sort(np.stack([a, b]), axis=0)):
        ok = False; break
check("P1-2 crossover conserves genes positionwise", ok)

xo0 = TwoPointCrossover(rate=0.0)
a = rng.integers(0, 2, 32, dtype=np.int8); b = rng.integers(0, 2, 32, dtype=np.int8)
c1, c2 = xo0.cross(Individual(a.copy(), 0.5), Individual(b.copy(), 0.7), rng)
check("P1-3 rate=0 -> parent copies",
      np.array_equal(c1.genome, a) and np.array_equal(c2.genome, b))

mut, L, trials = BitFlipMutation(), 256, 3000
flips = sum(int(mut.mutate(Individual(np.zeros(L, dtype=np.int8)), rng).genome.sum())
            for _ in range(trials))
emp = flips / (trials * L)
check(f"P1-4 empirical mutation rate {emp*L:.2f}/L", 0.8/L < emp < 1.2/L)

pop = Population([Individual(np.array([i], dtype=np.int8), float(i)) for i in range(10)])
sel = TournamentSelection(k=2)
counts = np.zeros(10)
for _ in range(5000):
    (w,) = sel.select(pop, 1, True, rng)
    counts[int(w.genome[0])] += 1
check("P1-5 tournament selection pressure", counts[9] > counts[0] * 5)

cell = config.Cell(50, 50)
ps, ws = config.derive_seeds(50, 50, 0)
r = MonolithicGA(config.build_fitness(cell, ps),
                 config.build_engine(cell, 40)).run(run_index=0, peak_seed=ps, worker_seed=ws)
bests = [g.best_fitness for g in r.convergence]
check("P1-6 elitism: best never regresses",
      all(bests[i+1] >= bests[i] for i in range(len(bests)-1)))
check("P1-7 evaluation count exact",
      r.total_evaluations == 50 + 49 * r.generations_run)

r2 = MonolithicGA(config.build_fitness(cell, ps),
                  config.build_engine(cell, 40)).run(run_index=0, peak_seed=ps, worker_seed=ws)
check("P1-8 reproducibility: identical trace",
      [g.best_fitness for g in r2.convergence] == bests)

# phase 2
ok = all(
    np.array_equal(unpack_chromosome(pack_chromosome(
        (g := rng.integers(0, 2, n, dtype=np.int8))), n), g)
    for n in (8, 100, 256, 1000, 7, 257)
)
check("P2-1 codec round-trip", ok)

cell = config.Cell(80, 60)
ok = True
for i in range(3):
    ps, ws = config.derive_seeds(80, 60, i)
    rm = MonolithicGA(config.build_fitness(cell, ps),
                      config.build_engine(cell, 60)).run(run_index=i, peak_seed=ps, worker_seed=ws)
    rw = WorkerGA(InProcessFitnessClient(config.CHROMOSOME_LENGTH, 60, ps),
                  config.build_engine(cell, 60)).run(run_index=i, peak_seed=ps, worker_seed=ws)
    if ([(g.generation, g.best_fitness) for g in rm.convergence]
            != [(g.generation, g.best_fitness) for g in rw.convergence]
            or rm.total_evaluations != rw.total_evaluations):
        ok = False; break
check("P2-2 monolith == worker (behavioural equivalence)", ok)
check("P2-3 latency: worker set, monolith null",
      rw.grpc_latency_mean_ms is not None and rm.grpc_latency_mean_ms is None)

print()
if failures:
    print(f"FAILED: {failures}")
    sys.exit(1)
print("ALL CHECKS PASS")
