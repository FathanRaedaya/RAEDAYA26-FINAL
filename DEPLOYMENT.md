# Deployment Documentation

This file is the project's deployment documentation, satisfying the deliverable
*"Deployment documentation or demo video: demonstrating the cloud-deployed
system running end-to-end"* (project specification, §2.3). It documents the
sequence used to deploy all three architectures, monolithic, microservices, and
Island Model, to Azure Kubernetes Service, and points to the evidence that the
sequence below is the one that actually produced the AKS-side dataset in this
repository, not a description of intent.

## What this deploys, and the evidence it ran

| Architecture | Manifests used | Evidence in this repo |
|---|---|---|
| Monolithic baseline | `deploy/Dockerfile.monolith`, `deploy/k8s/monolith-job.yaml` | `results_aks_multipod/npop500_P100_runs.json`, wall times 2.9-3.0 s |
| Microservices (flat) | `deploy/Dockerfile.{fitness,worker,orchestrator}`, `deploy/k8s/{fitness-service,ga-worker,orchestrator}.yaml` | `results_aks_multipod/npop500_P100_microservices_runs.json`, wall times 38.1-41.4 s |
| Island Model (I=4) | `deploy/Dockerfile.island`, `deploy/k8s/aks/aks-fitness-statefulset-i4.yaml`, `deploy/k8s/aks/aks-island-worker-i4.yaml`, `deploy/k8s/aks/aks-island-orchestrator.yaml`, `deploy/k8s/aks/aks-rabbitmq.yaml` | `results_aks_multipod/npop500_P100_islandI4_runs.json`, wall times 16.3-19.3 s; cluster state captured live in `results_aks_multipod/cluster_state.txt` and `pods_wide.txt` |

`cluster_state.txt` is a `kubectl get pods/nodes/statefulset/svc -o wide` snapshot
taken during the island deployment. It shows four `fitness-*` pods, four
`island-worker-*` pods, the orchestrator and RabbitMQ, all `Running` on a single
`aks-nodepool1-*` node, and the real cluster-assigned Service IPs, for example
`fitness-service` at `10.0.60.22`. This is a live cluster, not a local one.

This is a small verification pass, a single cell at three runs, not the
full campaign. The ratio it produces (microservices/monolith, this pass: 13.3x mean)
is not the same measurement as the report's headline 21.5x figure, which comes
from the separate, larger `results_aks/` campaign (15 runs, median). The two are
not comparable and this document does not claim otherwise; see Chapter 5,
Measurement Environments, for why cross-environment comparison is invalid here.

## Prerequisites

- Azure CLI (`az`), authenticated: `az login`
- `kubectl`, `docker`
- `pip install pyyaml` (needed by `validate_aks.py`, not in either requirements
  file, which cover the application's own runtime dependencies, not this
  validation script's)
- An Azure subscription with quota for one `Standard_D4s_v3` node

## 1. Provision

```bash
RG=ga-diss-rg
LOC=polandcentral
ACR=<pick a unique name>
AKS=ga-island-aks

az group create --name "$RG" --location "$LOC"
az acr create --resource-group "$RG" --name "$ACR" --sku Basic
az acr login --name "$ACR"
az aks create \
  --resource-group "$RG" --name "$AKS" \
  --node-count 1 --node-vm-size Standard_D4s_v3 \
  --attach-acr "$ACR" --generate-ssh-keys
az aks get-credentials --resource-group "$RG" --name "$AKS" --overwrite-existing
```

## 2. Build and push the five images

```bash
REG=$(az acr show --name "$ACR" --query loginServer --output tsv)
for svc in island fitness worker orchestrator monolith; do
  docker build -f deploy/Dockerfile.$svc -t "$REG/ga-$svc:v1" .
  docker push "$REG/ga-$svc:v1"
done
```

## 3. Validate the manifests before applying anything

```bash
python3 deploy/k8s/aks/validate_aks.py        # I=2 variant
python3 deploy/k8s/aks/validate_aks.py --i4   # I=4 variant, used below
```

Both check cross-file invariants, matching resource requests, matching
fitness-replica and island counts, without touching the cluster.

## 4. Monolithic baseline

`monolith-job.yaml` runs a single cell, Npop=500, P=100, three runs, matching
the evidence file above, not the full six-cell grid. Its container sleeps for
five minutes after the run so the pod stays reachable for retrieval, a
completed pod cannot be exec'd into, which is what `kubectl cp` needs.

```bash
sed "s|<REGISTRY>|$REG|g" deploy/k8s/monolith-job.yaml | kubectl apply -f -
kubectl wait --for=condition=Ready pod -l app=monolith-baseline --timeout=180s
POD=$(kubectl get pod -l app=monolith-baseline -o jsonpath='{.items[0].metadata.name}')

# wait for the run itself to finish inside the still-running pod;
# _convergence.json is the last file run_baseline.py writes per cell, so its
# existence means _runs.json and _summary.json are complete too
for i in $(seq 1 30); do
  kubectl exec "$POD" -- test -f /results/npop500_P100_convergence.json 2>/dev/null && break
  kubectl exec "$POD" -- test -f /results/FAILED 2>/dev/null && { echo "run failed, see: kubectl logs $POD"; break; }
  sleep 2
done

kubectl cp "$POD:/results" ~/aks_deploy_results/monolith
kubectl logs "$POD"
kubectl delete job monolith-baseline
```

A one-off `Job`, `restartPolicy: Never`, but not literally one pod-lifetime,
the sleep keeps it around deliberately. `/results` is an `emptyDir`, gone the
moment the Job is deleted, hence the explicit delete only after `cp` succeeds.

## 5. Microservices (flat REST/gRPC stack)

```bash
for f in fitness-service ga-worker orchestrator; do
  sed "s|<REGISTRY>|$REG|g" deploy/k8s/$f.yaml | kubectl apply -f -
done
kubectl rollout status deploy/fitness-service --timeout=180s
kubectl rollout status deploy/ga-worker --timeout=180s
kubectl rollout status deploy/orchestrator --timeout=180s

IP=$(kubectl get svc orchestrator -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
curl -X POST "http://$IP:8080/experiments" \
  -H 'Content-Type: application/json' \
  -d '{"population_size":500,"peak_count":100,"runs":3,"max_generations":500}'
curl "http://$IP:8080/experiments/<experiment_id>"

ORCH=$(kubectl get pod -l app=orchestrator -o jsonpath='{.items[0].metadata.name}')
kubectl cp "$ORCH:/app/results" ~/aks_deploy_results/microservices
```

`orchestrator` is a `LoadBalancer` Service, Azure assigns it a public IP directly.
The worker calls the fitness service over gRPC for every chromosome. `/app/results`
has no declared volume, it is the container's own filesystem and does not survive
pod deletion, copy it out before tearing this section down.

**Before moving to the Island Model below**, remove this section's objects.
`aks-fitness-statefulset-i4.yaml` in the next section defines its own Service
also named `fitness-service`, applying it on top of this one silently
repoints the flat stack's Service at the island pods instead:

```bash
kubectl delete -f deploy/k8s/orchestrator.yaml -f deploy/k8s/ga-worker.yaml -f deploy/k8s/fitness-service.yaml
```

## 6. Island Model (I=4, RabbitMQ ring)

Adapted from `deploy/k8s/aks/AKS_MULTIPOD.md`, whose own worked walkthrough
uses the I=2 files (`aks-fitness-statefulset.yaml`, `aks-island-worker.yaml`);
this section substitutes the I=4 variant, which is what actually produced the
evidence file above. See that document for the full walkthrough and
troubleshooting notes for either variant.

```bash
for f in aks-rabbitmq aks-fitness-statefulset-i4 aks-island-orchestrator; do
  sed "s|<REGISTRY>|$REG|g" deploy/k8s/aks/$f.yaml | kubectl apply -f -
done
kubectl wait --for=condition=Ready pod -l app=rabbitmq --timeout=300s
kubectl rollout status statefulset/fitness --timeout=300s
kubectl rollout status deploy/island-orchestrator --timeout=300s

sed "s|<REGISTRY>|$REG|g" deploy/k8s/aks/aks-island-worker-i4.yaml | kubectl apply -f -
kubectl get pods -o wide
kubectl logs -f island-worker-0
```

Four islands, one fitness replica each, RabbitMQ ring migration every ten
generations. The committed manifest runs three verification runs
(`RUNS: "3"`) at Npop=500, P=100.

## 7. Confirm what actually ran

```bash
kubectl get pods,statefulset,svc -o wide
kubectl exec deploy/island-orchestrator -- \
  python -c "import json,urllib.request; print(json.load(urllib.request.urlopen('http://localhost:8080/island-cells')))"
ORCH=$(kubectl get pod -l app=island-orchestrator -o jsonpath='{.items[0].metadata.name}')
kubectl cp "$ORCH:/app/results_multipod" ~/aks_deploy_results/islands
```

Compare against `results_aks_multipod/cluster_state.txt` and `pods_wide.txt` in
this repository, captured from a real run of this exact sequence.

## 8. Teardown

```bash
az group delete --name "$RG" --yes --no-wait
```

Deletes the resource group, cluster, node pool, and registry together.

## Known limitations of this deployment

- The Island Model here runs with every island sharing one AKS node
  (`podAffinity` pins the ring for a valid `wall_time_s` measurement, see
  Chapter 5 §5.4). No AKS figure exists for islands with independent capacity.
- The container images were built from whatever `requirements.txt` and
  `requirements-services.txt` specified at build time, unpinned at the time
  the datasets in this repository were collected. See Chapter 5, Limitations,
  for the full account.
- This verification pass (3 runs per cell) is not comparable to the report's
  main 15-run AKS campaign; ratios computed from it should not be quoted
  alongside the report's headline figures.
