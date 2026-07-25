# Cloud-based Genetic Algorithm Implementation using Microservices

- **Monolithic baseline** : single-process reference implementation.
- **Microservices decomposition** : Orchestrator → GA Worker (REST) → Fitness
  Service (gRPC).


## Repository layout

```
├── ga/                        # core: interfaces, operators, engine, instrumentation
├── problems/                  # P-PEAKS (benchmark) + OneMax (self-test)
├── config.py                  # experiment parameters, cells, shared seed derivation
├── run_baseline.py            # monolithic entrypoint
├── proto/fitness.proto        # fitness evaluation contract (gRPC + Protobuf)
├── services/
│   ├── serialization.py       # packed-binary chromosome codec (gRPC wire format)
│   ├── fitness_client.py      # FitnessClient: gRPC + in-process backends
│   ├── fitness_server.py      # Fitness Service: stateless gRPC endpoint
│   ├── worker.py              # WorkerGA: monolith loop + remote evaluation
│   ├── worker_app.py          # GA Worker service (REST, metric streaming)
│   └── orchestrator_app.py    # Orchestrator: lifecycle, aggregation, persistence
├── deploy/
│   ├── Dockerfile.{monolith,fitness,worker,orchestrator}
│   ├── docker-compose.yml     # local microservices stack
│   └── k8s/                   # Kubernetes manifests
├── scripts/gen_proto.sh       # generate gRPC stubs (run once per environment)
└── tests/test.py              # correctness + equivalence suite
```

## Requirements

```bash
pip install -r requirements.txt             # core (numpy)
pip install -r requirements-services.txt    # microservices (flask, grpc, ...)
```

## Monolithic baseline

```bash
python tests/test.py                   # correctness suite (11 checks)
python run_baseline.py --selftest      # OneMax sanity check
python run_baseline.py --quick         # smoke test (1 cell, 3 runs)
python run_baseline.py                 # all cells, 30 runs, G=500
```

## Microservices

Three services: **Orchestrator** (experiment lifecycle, REST+JSON), **GA
Worker** (owns population state, runs the loop), and **Fitness Service**
(stateless gRPC evaluation).

`WorkerGA` subclasses `MonolithicGA` and overrides only `_evaluate`, so under
shared seeds both configurations produce bit-identical trajectories — verified
in `tests/test.py` (check P2-2).

### Local run (in-process fitness, no cluster)

```bash
# terminal 1 — worker
PYTHONPATH=. python -m services.worker_app --port 8081
# terminal 2 — orchestrator
PYTHONPATH=. WORKER_URL=http://localhost:8081 python -m services.orchestrator_app --port 8080
# terminal 3 — submit an experiment
curl -X POST localhost:8080/experiments -H 'Content-Type: application/json' \
  -d '{"population_size":100,"peak_count":100,"runs":3,"max_generations":100}'
curl localhost:8080/experiments/<id>
```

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

### Kubernetes

```bash
# build & push the four images, then substitute <REGISTRY> in deploy/k8s/*.yaml
kubectl apply -f deploy/k8s/
kubectl scale deployment fitness-service --replicas=<k>
```
