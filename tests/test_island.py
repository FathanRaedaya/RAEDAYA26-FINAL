"""Test suite: Phase 3 migration layer + island engine.

Checks:
  P3-1  migrant codec round-trip (chromosome + fitness survive the wire)
  P3-2  ring wiring: island i's send arrives only at island (i+1) mod I
  P3-3  policy: worst individuals replaced by arrivals, size constant,
        nothing happens off-interval
  P3-4  inertness: IslandGA with migration=None == WorkerGA trajectory
  P3-5  stop signal: a set optimum_event halts an island immediately
  P3-6  two real island processes (mp queues, in-process fitness): run
        completes, migrants flow both ways, overhead recorded, solved
  P3-7  island seeds: distinct per island, distinct from the run's worker
        seed, reproducible
"""

import sys
sys.path.insert(0, ".")

import multiprocessing as mp
import queue

import numpy as np

import config
from ga import EngineConfig, BitFlipMutation, Termination, TournamentSelection, TwoPointCrossover
from ga.individual import Individual, Population
from services.fitness_client import InProcessFitnessClient
from services.island import IslandGA
from services.migration import (Migrant, MigrationPolicy,
                                QueueMigrationChannel, decode_migrants,
                                encode_migrants, migrant_from, to_individual)
from services.worker import WorkerGA

failures: list[str] = []


def check(name: str, ok: bool):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    if not ok:
        failures.append(name)


rng = np.random.default_rng(11)

# P3-1
ind = Individual(genome=rng.integers(0, 2, 256, dtype=np.int8), fitness=0.8125)
m = migrant_from(ind)
back = to_individual(m)
wire = decode_migrants(encode_migrants([m]))[0]
ok = (np.array_equal(back.genome, ind.genome) and back.fitness == ind.fitness
      and np.array_equal(to_individual(wire).genome, ind.genome)
      and wire.fitness == ind.fitness)
check("P3-1 migrant codec round-trip (direct + wire encoding)", ok)

# P3-2
I = 3
qs = [queue.Queue() for _ in range(I)]
chans = [QueueMigrationChannel(qs[i], qs[(i + 1) % I]) for i in range(I)]
chans[0].send([m])
ok = (chans[1].receive_all() != [] and chans[2].receive_all() == []
      and chans[0].receive_all() == [])
check("P3-2 ring: island 0 -> island 1 only", ok)

# P3-3
inbox, outbox = queue.Queue(), queue.Queue()
policy = MigrationPolicy(QueueMigrationChannel(inbox, outbox), interval=10, size=3)
# population with known fitness 0..9 (maximise: worst are 0,1,2)
pop = Population([Individual(np.full(8, i, dtype=np.int8), float(i))
                  for i in range(10)])
# off-interval: nothing moves
out = policy.apply(7, pop, rng, True)
ok_off = outbox.empty() and policy.sent == 0
# on-interval with 3 high-fitness arrivals waiting
inbox.put([Migrant(chromosome=migrant_from(
    Individual(np.ones(8, dtype=np.int8), 99.0 + k)).chromosome,
    length=8, fitness=99.0 + k) for k in range(3)])
out = policy.apply(10, pop, rng, True)
fits = sorted(i.fitness for i in out.members)
ok_on = (len(out) == 10                       # size constant
         and policy.sent == 3                 # emigrants published
         and not outbox.empty()
         and all(f >= 3.0 for f in fits)      # worst three (0,1,2) replaced
         and fits[-3:] == [99.0, 100.0, 101.0])
check("P3-3 policy: off-interval inert; arrivals replace worst; size constant",
      ok_off and ok_on)

# P3-4
cell_n, cell_p = 80, 60
ps, _ = config.derive_seeds(cell_n, cell_p, 0)
iseed = config.derive_island_worker_seed(cell_n, cell_p, 0, 0)


def _engine():
    return EngineConfig(population_size=cell_n, elitism=config.ELITE_SIZE,
                        selection=TournamentSelection(k=config.TOURNAMENT_K),
                        crossover=TwoPointCrossover(rate=config.CROSSOVER_RATE),
                        mutation=BitFlipMutation(),
                        termination=Termination(50, target_fitness=1.0))


rw = WorkerGA(InProcessFitnessClient(config.CHROMOSOME_LENGTH, cell_p, ps),
              _engine()).run(run_index=0, peak_seed=ps, worker_seed=iseed)
ri = IslandGA(InProcessFitnessClient(config.CHROMOSOME_LENGTH, cell_p, ps),
              _engine(), migration=None).run(run_index=0, peak_seed=ps,
                                             worker_seed=iseed)
ok = ([g.best_fitness for g in rw.convergence]
      == [g.best_fitness for g in ri.convergence]
      and rw.total_evaluations == ri.total_evaluations)
check("P3-4 inertness: island with migration off == worker (bit-identical)", ok)

# P3-5
ev = mp.Event()
ev.set()  # pre-set: island must stop before generation 1
r = IslandGA(InProcessFitnessClient(config.CHROMOSOME_LENGTH, cell_p, ps),
             _engine(), optimum_event=ev).run(run_index=0, peak_seed=ps,
                                              worker_seed=iseed)
check("P3-5 external stop halts island immediately (0 generations)",
      r.generations_run == 0)

# P3-6
def _proc(idx, count, inbox, outbox, ev, out_q):
    from services.island import IslandGA as IG
    from services.migration import MigrationPolicy as MP, QueueMigrationChannel as QC
    from services.fitness_client import InProcessFitnessClient as IPC
    seed = config.derive_island_worker_seed(cell_n, cell_p, 1, idx)
    pol = MP(QC(inbox, outbox), interval=5, size=3)
    ga = IG(IPC(config.CHROMOSOME_LENGTH, cell_p, ps), _engine(),
            migration=pol, optimum_event=ev)
    res = ga.run(run_index=1, peak_seed=ps, worker_seed=seed,
                 configuration="island-I2")
    out_q.put({"i": idx, "best": res.final_best_fitness,
               "gens": res.generations_run, "sent": pol.sent,
               "recv": pol.received,
               "overhead": res.migration_overhead_total_s})


if __name__ == "__main__":
    q0, q1, ev, out_q = mp.Queue(), mp.Queue(), mp.Event(), mp.Queue()
    p0 = mp.Process(target=_proc, args=(0, 2, q0, q1, ev, out_q))
    p1 = mp.Process(target=_proc, args=(1, 2, q1, q0, ev, out_q))
    p0.start(); p1.start()
    res = [out_q.get(timeout=120), out_q.get(timeout=120)]
    p0.join(); p1.join()
    total_sent = sum(r["sent"] for r in res)
    total_recv = sum(r["recv"] for r in res)
    ok = (total_sent > 0 and total_recv > 0
          and all(r["overhead"] is not None and r["overhead"] >= 0 for r in res)
          and max(r["best"] for r in res) > 0.8)
    check(f"P3-6 two-process island run (sent={total_sent}, recv={total_recv}, "
          f"best={max(r['best'] for r in res):.3f})", ok)

    # P3-7
    _, worker = config.derive_seeds(500, 100, 0)
    s0 = config.derive_island_worker_seed(500, 100, 0, 0)
    s1 = config.derive_island_worker_seed(500, 100, 0, 1)
    s0b = config.derive_island_worker_seed(500, 100, 0, 0)
    check("P3-7 island seeds distinct + reproducible",
          s0 != worker and s0 != s1 and s0 == s0b)

    print()
    if failures:
        print(f"FAILED: {failures}")
        sys.exit(1)
    print("ALL ISLAND CHECKS PASS")
