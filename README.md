# Cloud-based Genetic Algorithm Implementation using Microservices

- **Monolithic baseline**: single-process reference implementation.
- **Microservices decomposition**: Orchestrator -> GA Worker (REST) -> Fitness
  Service (gRPC).
- **Island Model extension**: the population partitioned across island
  processes with ring migration, locally over queues or over RabbitMQ.

All three run the identical GA pipeline on the P-PEAKS benchmark. Measured
differences are attributable to architecture alone.

## Repository layout

```
├── ga/                        # core: interfaces, operators, engine, instrumentation
├── problems/                  # P-PEAKS (benchmark) + OneMax (self-test)
├── config.py                  # experiment parameters, cells, shared seed derivation
├── run_baseline.py            # monolithic entrypoint
├── run_islands.py             # island model entrypoint
├── analysis/analyse.py        # Mann-Whitney U, Bonferroni, Vargha-Delaney A12, regression
├── regenerate_summaries.py    # rebuild *_summary.json from raw *_runs.json
├── proto/fitness.proto        # fitness evaluation contract (gRPC + Protobuf)
├── services/
│   ├── serialization.py       # packed-binary chromosome codec (gRPC wire format + migration)
│   ├── fitness_client.py      # FitnessClient: gRPC + in-process backends
│   ├── fitness_server.py      # Fitness Service: stateless gRPC endpoint
│   ├── worker.py              # WorkerGA: monolith loop + remote evaluation
│   ├── worker_app.py          # GA Worker service (REST, metric streaming)
│   ├── orchestrator_app.py    # Orchestrator: lifecycle, aggregation, persistence
│   ├── island.py              # IslandGA: WorkerGA + migration + global stop
│   ├── island_app.py          # island pod entrypoint (one island per pod)
│   ├── island_results.py      # island-run aggregation shared by both island paths
│   └── migration.py           # migrant codec, queue/RabbitMQ channels, ring policy
├── DEPLOYMENT.md              # AKS deployment walkthrough, end to end (deliverable §2.3)
├── deploy/
│   ├── Dockerfile.{monolith,fitness,worker,orchestrator,island}
│   ├── docker-compose.yml     # local microservices stack (+ rabbitmq)
│   └── k8s/                   # Kubernetes manifests. MULTIPOD.md documents the
│                              #   multi-pod island stack, k8s/aks/ the AKS variant
├── scripts/
│   ├── gen_proto.sh           # generate gRPC stubs (run once per environment)
│   ├── run_micro_campaign.py  # microservices campaign driver: E1+E2 over REST
│   └── aks_campaign/          # AKS campaign driver + Prometheus setup (see its README)
├── results/                   # local campaign dataset
├── results_aks/               # AKS campaign dataset
├── results_multipod/          # kind multi-pod campaign dataset
├── results_aks_multipod/      # AKS deployability artefacts, not measurement data
├── tests/test_monolith_micro.py  # Phase 1+2 correctness + equivalence suite
├── tests/test_island.py       # Phase 3 migration + equivalence suite
└── tests/test_multipod.py     # broker-mediated global stop + aggregation suite
```

## Requirements

```bash
pip install -r requirements.txt             # core (numpy)
pip install -r requirements-services.txt    # microservices (flask, grpc, ...)
pip install pyyaml                          # only for deploy/k8s/aks/validate_aks.py
```

`pyyaml` is deliberately outside both requirements files: the manifest validator
needs it, nothing the experiments run does.

## Monolithic baseline

```bash
python tests/test_monolith_micro.py    # correctness suite (11 checks)
python run_baseline.py --selftest      # OneMax sanity check
python run_baseline.py --quick         # smoke test (1 cell, 3 runs)
python run_baseline.py                 # all cells, 30 runs, G=500
```

Verified: P-PEAKS matches brute force. Operators behave per spec, with
two-point crossover conserving genes, mutation empirically ~1/L, k=2
tournament pressure. Elitism holds, evaluation counts are exact, identical
seeds reproduce identical traces.

## Microservices

Three services: **Orchestrator** (experiment lifecycle, REST+JSON), **GA
Worker** (owns population state, runs the loop), **Fitness Service**
(stateless gRPC evaluation).

`WorkerGA` subclasses `MonolithicGA` and overrides only `_evaluate`. Under
shared seeds both configurations produce bit-identical trajectories, verified
in `tests/test_monolith_micro.py` (check P2-2) and again end-to-end over HTTP.
The only difference left to measure is the cost of distribution.

### Local run (in-process fitness, no cluster)

```bash
# terminal 1: worker
PYTHONPATH=. python -m services.worker_app --port 8081
# terminal 2: orchestrator
PYTHONPATH=. WORKER_URL=http://localhost:8081 python -m services.orchestrator_app --port 8080
# terminal 3: submit an experiment
curl -X POST localhost:8080/experiments -H 'Content-Type: application/json' \
  -d '{"population_size":100,"peak_count":100,"runs":3,"max_generations":100}'
curl localhost:8080/experiments/<id>
```

The full E1+E2 campaign has a one-command driver, symmetric with
`run_baseline.py` and `run_islands.py`:
`python scripts/run_micro_campaign.py --expect-backend inprocess --out <fresh-dir>`.
It gates on the worker's `/health` fitness backend, refusing to overwrite
existing results.

### gRPC path

```bash
./scripts/gen_proto.sh                                   # generate stubs (once)
python -m services.fitness_server --port 50051           # fitness service
FITNESS_BACKEND=grpc FITNESS_TARGET=localhost:50051 \
  python -m services.worker_app --port 8081              # worker via gRPC
```

Or run the whole stack in containers:

```bash
docker compose -f deploy/docker-compose.yml up --build
```

Stubs are generated inside the images at build time.

### Kubernetes

**`DEPLOYMENT.md` is the deployment walkthrough**: provisioning the AKS cluster,
building and pushing the five images, and bringing up each of the three
architectures in turn, with the commands that produced `results_aks_multipod/`.
`deploy/k8s/MULTIPOD.md` covers the local kind stack and
`deploy/k8s/aks/AKS_MULTIPOD.md` the AKS island stack in full.

The three architectures are deployed one at a time, so do not apply
`deploy/k8s/` as a directory. Two things break if you do. `fitness-service.yaml`
and `fitness-statefulset.yaml` both define a Service named `fitness-service`
with different selectors, so whichever lands last silently repoints the other.
And the island manifests there (`fitness-statefulset.yaml`,
`island-orchestrator.yaml`, `island-worker.yaml`) carry local kind tags
(`ga-fitness:kind`, `ga-island:kind`) rather than a `<REGISTRY>` placeholder:
they target a kind cluster. The AKS island variants, which do carry the
placeholder, are in `deploy/k8s/aks/`, and have a validator to run first:

```bash
python3 deploy/k8s/aks/validate_aks.py --i4   # cross-file invariants, no cluster
```

Scaling the flat microservices fitness tier is
`kubectl scale deployment fitness-service --replicas=<k>`.

Resource requests/limits in the manifests reflect each service's profile: the
GA Worker is CPU-heavy, the Fitness Service is sized for concurrent calls.
Per-pod CPU and memory were captured on-cluster for every measured workload:
monolith 78-86% CPU, microservices worker 25-28%, island pods 80-102%. Those
figures come from kubelet cAdvisor: `scripts/aks_campaign/prometheus.yaml`
discovers nodes, not pods. The `prometheus.io/scrape` annotations on the
long-running service pods are declarative only, and played no part in the
measurement.

### Statelessness

Each Evaluate request is fully self-contained, carrying (length, peak_count,
peak_seed), so any Fitness Service replica can serve any request. Replicas
memoise the deterministic peak matrix as a pure cache. Identical requests give
identical responses on every replica, preserving stateless semantics while
avoiding rebuilding a P×N matrix per call.

### Verified in this environment

- Codec round-trip exact for all lengths including non-byte-aligned. A 256-bit
  chromosome is 32 bytes on the wire, against ~770 as a JSON int array.
- Monolith vs worker: bit-identical trajectories over 3 seeded runs.
- Live control plane on localhost: the orchestrator dispatched 3 runs to the
  worker over REST, streamed per-generation metrics, aggregated them, persisted
  the shared-schema JSON. The HTTP-dispatched run was identical to a local
  monolith run under the same seeds.
- Per-call latency is recorded by the worker (`grpc_latency_*`) and null in the
  monolith. `migration_overhead_total_s` is null in both, populated by the
  island runs.
- gRPC wire transport verified end to end: against a live Fitness Service on
  localhost, through the docker compose stack, on AKS. Per-call latency
  measured on-cluster ranges from 1.31 ms (microservices, P=100) to 3.34 ms
  (island-I8) as cell means. Individual run means span 1.09-4.94 ms.

## Island Model

The population is partitioned across I islands, each an independent
`IslandGA` (a `WorkerGA` subclass) in its own OS process. Separate processes
rather than threads, because the GIL serialises CPU-bound threads and would
corrupt the timing comparison.

Every Δg=10 generations each island tournament-selects m=5 emigrants as copies,
the sender keeping its own, then sends them to its ring neighbour (island i ->
(i+1) mod I). Arrivals carry the packed chromosome plus pre-evaluated fitness,
using the same codec as gRPC. They replace the receiver's worst individuals
without re-evaluation, integrated non-blocking, so an island never waits on
migration. A shared optimum event stops all islands as soon as any island
reaches fitness 1.0.

Transport is either `multiprocessing.Queue` (local, default) or RabbitMQ
(`--broker rabbitmq`, matching `deploy/k8s/rabbitmq.yaml` and the compose
stack). Runs are labelled `configuration=island-I{count}` in the shared
schema, with `island_count` and `migration_overhead_total_s` populated. Per
run, best fitness is the max across islands, wall time spans the earliest
island start to the latest finish, evaluations and overhead are summed.

```bash
python tests/test_island.py            # migration + equivalence suite (7 checks)
python tests/test_multipod.py          # broker stop suite (broker half skips without RabbitMQ)
python run_islands.py --quick          # smoke test (2 islands, 2 runs)
python run_islands.py --e1             # I=4 across Npop {100,250,500,1000}, P=100
python run_islands.py --e3             # I in {2,4,8,16} at Npop=500, P=100
```

Verified in `tests/test_island.py`: the migrant codec round-trips exactly, the
ring sends only to the next island, off-interval generations are inert,
arrivals replace the worst at constant sub-population size, an island with
migration disabled is bit-identical to `WorkerGA`, the shared stop halts
islands immediately, island seeds are distinct and reproducible.

## Datasets

Produced in different measurement regimes. **Wall times are not comparable
between datasets.**

| Directory | Regime | Coverage |
|---|---|---|
| `results/` | Local, single machine. Fitness evaluated in-process, no network in the measured path. | 20 cells x 30 runs: 6 monolithic, 7 microservices, 7 island |
| `results_aks/` | AKS cluster. Fitness evaluated over real gRPC, island migration over RabbitMQ, per-pod CPU/memory from Prometheus. | 6 cells x 15 runs: 2 monolithic, 2 microservices, 2 island |
| `results_multipod/` | Local kind cluster, one pod per island, dedicated fitness replica per island, frozen provisioning. Two measurement regimes, described in the sub-folder guide below. | Stage arms at P in {100..4000}, 15 runs per cell |
| `results_aks_multipod/` | AKS deployability pass, **not measurement data**. Validates that all three architectures deploy and complete runs on AKS. | 3 cells x 3 runs |

In `results/`, `cpu_utilisation_pct` and `memory_mb_prometheus` are null
because there is no cluster. Recorded evaluation latency is the in-process call
path at 0.03-0.15 ms per cell rather than a network round trip. On AKS the same
field reads 1.31-3.34 ms. In `results_aks/`, the island cells ran as I
processes inside a single pod, so their wall times measure networked migration
overhead, not multi-node parallelism. Those cells also targeted the shared
`fitness-service` name rather than a dedicated replica per island, so several
islands could land on one fitness replica through gRPC channel pinning.

Every cell is three files: `*_runs.json` (per-run rows in the shared schema),
`*_summary.json` (aggregates), `*_convergence.json` (per-generation traces).

### `results_multipod/` sub-folders

A host compute-rate discontinuity separates two measurement sessions, so wall
times are comparable only within a regime.

| Sub-folder | Contents |
|---|---|
| `sweep_lowP/` | P=100, 200 and 1000 measured in a single session, plus the calibration cells bracketing it. Valid across P |
| `sweep_highP/` | P=2000, 3000 and 4000 in the same regime. Valid across P |
| `arm_P100/` | the earlier measurement session at P=100, superseded by `sweep_lowP/`. Retained for provenance. Not loaded for analysis |
| `arm_P200/`, `arm_P1000/` | the same earlier session at those levels, superseded by `sweep_lowP/` once the host compute-rate discontinuity was established. Retained for provenance. Not loaded for analysis |
| `combined/` | the assembly fed to `analysis/analyse.py` |
| `drift/` | the diagnostic that established the discontinuity |
| `contended/` | gRPC channel-pinning pathology, before the fix |
| `dedicated/` | verification of the dedicated-replica fix |
| `replay/` | **not a measurement**: a StatefulSet restart replayed a completed cell |
| `mixed/` | **not a measurement**: 14 replayed runs and one fresh run in one file |

The three `arm_` folders must not be used for analysis. They belong to the
pre-drift session. `combined/` draws its cells from `sweep_lowP/` and
`sweep_highP/` instead. `replay/` and `mixed/` parse cleanly and carry the
correct run count, but must never be loaded for analysis.

## Analysis

```bash
python regenerate_summaries.py --results results   # rebuild summaries from raw runs
python analysis/analyse.py --results results       # pairwise tests, effect sizes, regression
```

`analyse.py` runs Mann-Whitney U on every configuration pair within a cell,
Bonferroni-corrects across the pairs in that cell, reports Vargha-Delaney A12
with magnitude labels, then fits wall time against peak count P per
configuration to solve for the crossover point. Identical and zero-variance
samples are detected before the test is called and reported as such. Duplicate
cells are reported, with the larger sample kept.

`regenerate_summaries.py` recomputes every `*_summary.json` from its
`*_runs.json`. It never re-runs an experiment.
