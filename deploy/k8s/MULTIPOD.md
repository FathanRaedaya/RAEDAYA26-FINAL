# Multi-pod Island Model on local Kubernetes (kind)

Runs Phase 3 with each island as its own pod: migration over RabbitMQ, the
global stop over a RabbitMQ fanout exchange, fitness over gRPC, with results
aggregated by the orchestrator into the standard three-file schema.

Nothing here writes to `results/`, `results_aks/`, or the archive. Pod results
land in `results_multipod/` inside the orchestrator pod and are copied out with
`kubectl cp`.

## Single-node constraint

**All island pods must run on one node.** A run's wall time is measured from the
earliest island loop start to the latest island loop end, so those timestamps
must come from a single machine clock. Across nodes, clock skew would be folded
directly into the headline metric. `island-worker.yaml` enforces co-location with
a `requiredDuringSchedulingIgnoredDuringExecution` podAffinity on
`kubernetes.io/hostname`. Kind's default single-node cluster satisfies it
trivially. **Cross-node island deployment is out of scope.**

## Sizing on this machine

The WSL VM has **16 cores and 7.4 GB RAM**. Islands request 500m CPU each
(limit 2, see the resource comment in `island-worker.yaml`: measured at
~0.46 core sustained, so a 1-core limit was clipping bursts). At I=4 the
whole stack requests 2000m for the islands, 1000m for the two fitness
replicas, 500m for RabbitMQ and 250m for the orchestrator, 3750m (3.75
CPU) and 1.9 GB total, which fits comfortably.

Sizing at higher I has not been re-verified against this figure. An
earlier version of this file assumed a 1-CPU-per-island request and
concluded I=16 would not schedule and I=8 was the practical ceiling; that
reasoning no longer holds now the request is 500m. Do not trust either
number until someone re-derives them, or actually schedules I=16 on this
machine and reports what happened.

---

## 1. Install kind if absent

```bash
kind version || {
  KIND_VER=$(curl -s https://api.github.com/repos/kubernetes-sigs/kind/releases/latest \
             | grep -oP '"tag_name": "\K[^"]+')
  curl -Lo /tmp/kind "https://kind.sigs.k8s.io/dl/${KIND_VER}/kind-linux-amd64"
  chmod +x /tmp/kind && sudo mv /tmp/kind /usr/local/bin/kind
  kind version
}
```

Expected: `kind v0.xx.x go1.xx.x linux/amd64`. `kubectl` is already installed
(v1.36.1) and Docker must be running with WSL integration enabled for
`Ubuntu-24.04`.

## 2. Create the cluster

```bash
kind create cluster --name ga-multipod
kubectl config use-context kind-ga-multipod
kubectl get nodes
```

Expected: one node, `Ready`, named `ga-multipod-control-plane`. One node is
what we want. See the single-node constraint above.

## 3. Build the images

```bash
cd /path/to/repo
docker build -f deploy/Dockerfile.island  -t ga-island:kind  .
docker build -f deploy/Dockerfile.fitness -t ga-fitness:kind .
docker images | grep -E 'ga-(island|fitness):kind'
```

Expected: both images listed, ~540 MB each.

`ga-island` serves two roles, the island pods and the island orchestrator,
because aggregating a run row needs `config.py` and `regenerate_summaries.py`,
which the Phase 2 orchestrator image does not carry. One image, two `command:`
overrides, so the two cannot drift. `Dockerfile.worker` and
`Dockerfile.orchestrator` are untouched.

## 4. Load the images into kind

kind nodes have their own image store and **cannot see your local Docker
images**. They must be loaded in. The manifests use `imagePullPolicy: IfNotPresent`
with a non-`latest` tag so nothing is ever pulled from a registry.

```bash
kind load docker-image ga-island:kind  --name ga-multipod
kind load docker-image ga-fitness:kind --name ga-multipod
docker exec ga-multipod-control-plane crictl images | grep ga-
```

Expected: both `ga-island` and `ga-fitness` listed inside the node.

## 5. Deploy the stack

Order matters: the broker, fitness service and orchestrator should be up before
the islands start. The islands tolerate a slow start anyway (they retry their
broker connections and wait at a start gate), but deploying in order keeps the
logs clean.

```bash
cd /path/to/repo

kubectl apply -f deploy/k8s/rabbitmq.yaml
kubectl apply -f deploy/k8s/island-orchestrator.yaml

# fitness-service.yaml carries a <REGISTRY> placeholder for AKS. Rewrite it to
# the kind-local tag on the way in, leaving the committed file untouched.
sed 's|<REGISTRY>/ga-fitness:v1|ga-fitness:kind|' \
    deploy/k8s/fitness-service.yaml | kubectl apply -f -

kubectl rollout status deploy/rabbitmq --timeout=180s
kubectl rollout status deploy/island-orchestrator --timeout=180s
kubectl rollout status deploy/fitness-service --timeout=180s
```

Expected: three `successfully rolled out` lines.

## 6. Run one cell

The islands begin work as soon as the StatefulSet exists: creating it *is* the
trigger. The verification cell is **Npop=500, P=100, I=4, 15 runs, G=500**, which
is what `island-worker.yaml` already specifies.

```bash
kubectl apply -f deploy/k8s/island-worker.yaml
kubectl get pods -l app=island-worker -w    # Ctrl-C once all 4 are Running
```

Expected: `island-worker-0` .. `island-worker-3`, all `Running`, all on the same
node. Confirm co-location and that each island took its ordinal as its index:

```bash
kubectl get pods -l app=island-worker -o wide
kubectl logs island-worker-0 | head -3
```

Expected from the log: `island 0/4  Npop=500 P=100 G=500  runs=0..14`.

Watch progress. Each island prints one line per completed run:

```bash
kubectl logs -f island-worker-0
```

Expected, three times with rising run indices:

```
  run 0: best=1.0000 gens=NNN migr=NNN/NNN
```

A `waiting at gate for run ...: n/4 islands ready` line before a run is normal
and desirable. That is the start barrier holding the ring together so no island
begins measuring before the others exist.

Check the orchestrator's view at any point:

```bash
kubectl exec deploy/island-orchestrator -- \
  python -c "import urllib.request;print(urllib.request.urlopen('http://localhost:8080/island-cells').read().decode())"
```

Expected once finished:
`{"cells": {"npop500_P100_islandI4": {"island_count": 4, "runs": [0,1,2,...,14]}}, ...}`

The pods idle after their last run rather than exiting, because a StatefulSet
pod's `restartPolicy` is always `Always` and a container that exits 0 would be
restarted and replay every run. The final log line is
`idling (IDLE_AFTER_COMPLETE=1). Scale the StatefulSet to 0 to release the pods`.

## 7. Collect the results

```bash
mkdir -p ~/multipod_results
POD=$(kubectl get pod -l app=island-orchestrator -o jsonpath='{.items[0].metadata.name}')
kubectl cp "$POD:/app/results_multipod" ~/multipod_results
ls -la ~/multipod_results
```

Expected three files:

```
npop500_P100_islandI4_runs.json
npop500_P100_islandI4_summary.json
npop500_P100_islandI4_convergence.json
```

Sanity-check them against the frozen local results, same schema, same cell:

```bash
cd /path/to/repo
.venv/bin/python -c "
import json
s = json.load(open('$HOME/multipod_results/npop500_P100_islandI4_summary.json'))
r = json.load(open('$HOME/multipod_results/npop500_P100_islandI4_runs.json'))
print('runs        :', s['runs'])
print('island_count:', s['island_count'])
print('success rate:', s['optimum_success_rate'])
print('best fitness:', round(s['final_best_fitness']['mean'], 4))
print('wall time s :', round(s['wall_time_s']['mean'], 3), '+/-', round(s['wall_time_s']['std'], 3))
print('migr sent/recv per run:', [(x['migrants_sent'], x['migrants_received']) for x in r])
print('generations_run       :', [x['generations_run'] for x in r])
"
```

Expect `runs: 15`, `island_count: 4`, with a schema identical to
`results/npop500_P100_islandI4_summary.json`. Wall times will be **higher** than
the local multiprocess figures: migration and the global stop both cross a real
broker now. That cost is deliberately left inside the measurement.

## 8. Tear down

```bash
kubectl delete -f deploy/k8s/island-worker.yaml
kubectl delete -f deploy/k8s/island-orchestrator.yaml
kubectl delete -f deploy/k8s/rabbitmq.yaml
sed 's|<REGISTRY>/ga-fitness:v1|ga-fitness:kind|' \
    deploy/k8s/fitness-service.yaml | kubectl delete -f -

kind delete cluster --name ga-multipod
```

Copy the results out **before** deleting the cluster. The orchestrator's
`results_multipod` is an `emptyDir` and goes with the pod.

## Changing the cell

Edit the `env` block in `island-worker.yaml` (`NPOP`, `PEAKS`, `RUNS`,
`MAX_GENERATIONS`, `RUN_ID`) and the replica count. `ISLAND_COUNT` and
`replicas` must agree. The islands form a ring whose size each of them needs to
know. A mismatch leaves the ring open.

Give each fresh campaign a new `RUN_ID`: queue and exchange names are derived
from it, so a new id guarantees no run inherits a previous one's migrants or
stop message.

```bash
kubectl scale statefulset island-worker --replicas=8   # with ISLAND_COUNT=8
```

## Troubleshooting

| Symptom | Cause |
|---|---|
| Pods `Pending` | Not enough allocatable CPU. Check `kubectl describe pod island-worker-0`. At 1 CPU per island the node needs I + ~1.5 cores. |
| `ErrImageNeverPull` / `ImagePullBackOff` | Step 4 skipped, or the image was rebuilt without reloading. Re-run `kind load docker-image`. |
| Islands log gate waits forever | Fewer pods running than `ISLAND_COUNT`, so the ring never completes. Reconcile `replicas` with `ISLAND_COUNT`. |
| `cannot derive ISLAND_INDEX from hostname` | Run outside a StatefulSet, where the pod name has no ordinal. Set `ISLAND_INDEX` explicitly. |
| Pods restart and replay runs | `IDLE_AFTER_COMPLETE` is not `"1"`. A StatefulSet always restarts a container that exits. |
