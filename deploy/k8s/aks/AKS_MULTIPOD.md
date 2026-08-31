# Multi-pod Island Model on AKS (deployability pass)

> ## READ THIS BEFORE RUNNING ANYTHING
>
> **This pass validates that the multi-pod island architecture deploys and runs on
> managed cloud Kubernetes. It is not a performance measurement. No number it
> produces may be compared with any number from Stage A-E.**
>
> The student subscription's 4 vCPU quota cannot supply the provisioning policy
> the measured campaign depends on: one dedicated fitness replica per island, at
> a 2500m limit each, plus an island pod at a 2 CPU limit each, plus the broker,
> all on one node. On a 4 vCPU node the sum of the limits exceeds the machine, so
> the pods contend for CPU and every wall time is inflated by an amount nobody
> controls or measured.
>
> The kind campaign held provisioning fixed as an experimental control precisely
> so that architecture was the only thing varying across the three. This
> manifest set breaks that control deliberately, in exchange for running on a
> real managed cluster. **Timings collected here measure deployability only.**
> Report them, if at all, as "the architecture deploys and completes runs on
> AKS", never as a data point on any wall-time curve, ratio, or regression.

## What is different from `deploy/k8s/`

Exactly two things, neither of which touches the architecture:

| | kind (measured) | AKS (deployability) |
|---|---|---|
| island CPU **request** | 500m | 300m (I=2) / 200m (I=4) |
| fitness CPU **request** | 900m | 400m (I=2) / 250m (I=4) |
| rabbitmq CPU **request** | 500m | 250m |
| orchestrator CPU **request** | 250m | 150m |
| every CPU **limit** | unchanged | unchanged |
| image references | `ga-*:kind` | `<REGISTRY>/ga-*:v1` |
| RUNS | 15 | 3 (verification cell) |

A request is a scheduling reservation: it decides whether the scheduler will
place the pod, nothing more. Limits are what actually govern how much CPU a
container may consume. They are left byte-identical to the kind manifests so
that the diff between the two manifest sets is unambiguous and reviewable.

Reserved CPU at I=2: `2*300m + 2*400m + 250m + 150m = 1.80 vCPU`.
Reserved CPU at I=4: `4*200m + 4*250m + 250m + 150m = 2.20 vCPU`.
Both fit the ~2.5 vCPU that remains usable on a 4 vCPU node after the kubelet
reservation and the AKS system pods (coredns, konnectivity, csi drivers,
kube-proxy, metrics-server).

The **single-node constraint is unchanged and still load-bearing**: a run's wall
time spans the earliest island loop start to the latest island loop end, so all
timestamps must come from one machine clock. `aks-island-worker.yaml` keeps the
self-referential podAffinity on `kubernetes.io/hostname`. The node pool must
therefore have one node big enough for the entire ring, so do not "fix" a Pending
pod by adding a second node.

---

## Sequence

Set these once. `$ACR` must be globally unique.

```bash
RG=ga-diss-rg
LOC=polandcentral
ACR=gadissmultipodacr
AKS=ga-island-aks
```

> **Region.** `uksouth` is **not** available on this subscription. The policy
> assignment *"Allowed resource deployment regions"* permits only `italynorth`,
> `polandcentral`, `germanywestcentral`, `switzerlandnorth`, `spaincentral`.
> `polandcentral` is used: it is on the list, offers `Standard_D4s_v3`, plus it was
> the cheapest viable option. Keep the ACR in the same region as the cluster, or
> image pulls incur cross-region bandwidth charges.
>
> **Provider registration.** `Microsoft.ContainerRegistry`,
> `Microsoft.ContainerService`, `Microsoft.Compute` and `Microsoft.Network` are
> already `Registered` on this subscription, so the `az provider register` steps
> some guides include are unnecessary here. Verify with
> `az provider show --namespace Microsoft.ContainerService --query registrationState -o tsv`.

### 1. Sign in and select the subscription

```bash
az login
az account show --output table
```

Expected: a table with your subscription name and `State  Enabled`. If several
subscriptions are listed, pin one with `az account set --subscription "<name>"`.

### 2. Resource group

```bash
az group create --name $RG --location $LOC --output table
```

Expected: one row, `ProvisioningState  Succeeded`.

### 3. Container registry

```bash
az acr create --resource-group $RG --name $ACR --sku Basic --output table
az acr login --name $ACR
```

Expected: `Login Succeeded`. Note the login server:

```bash
az acr show --name $ACR --query loginServer --output tsv
```

Expected: `<acrname>.azurecr.io`. This value is what replaces `<REGISTRY>`.

### 4. Cluster: one node, large enough for the whole ring

```bash
az aks create \
  --resource-group $RG --name $AKS \
  --node-count 1 --node-vm-size Standard_D4s_v3 \
  --attach-acr $ACR \
  --generate-ssh-keys --output table
```

Expected: several minutes, then `ProvisioningState  Succeeded`. One node of
4 vCPU is the whole quota. `--node-count 1` is not a cost saving, it is the
single-node constraint.

```bash
az aks get-credentials --resource-group $RG --name $AKS --overwrite-existing
kubectl config current-context
```

Expected: `ga-island-aks`. **Verify this before every kubectl command below**.
A stale context is the single easiest way to fire these manifests at the wrong
cluster.

```bash
kubectl get nodes -o wide
kubectl describe node $(kubectl get nodes -o jsonpath='{.items[0].metadata.name}') \
  | grep -A6 'Allocated resources'
```

Expected: one node, `Ready`. The allocated-resources block shows what the AKS
system pods already reserve. The remaining CPU is what the ring must fit into.

### 5. Build and push the images

From the repository root:

```bash
REG=$(az acr show --name $ACR --query loginServer --output tsv)
docker build -f deploy/Dockerfile.island  -t $REG/ga-island:v1  .
docker build -f deploy/Dockerfile.fitness -t $REG/ga-fitness:v1 .
docker push $REG/ga-island:v1
docker push $REG/ga-fitness:v1
```

Expected: each push ends with a digest line. Confirm:

```bash
az acr repository list --name $ACR --output table
```

Expected: `ga-fitness` and `ga-island`.

Only two images are needed. `ga-island` serves both the island pods and the
island-orchestrator (the Phase 2 orchestrator image lacks `config.py`). The
flat-microservices comparator is not part of this pass.

### 6. Render `<REGISTRY>` and apply

Render into a scratch directory. The committed manifests keep their
placeholders and are never rewritten in place:

```bash
mkdir -p /tmp/aks-rendered
for f in deploy/k8s/aks/aks-*.yaml; do
  sed "s|<REGISTRY>|$REG|g" "$f" > "/tmp/aks-rendered/$(basename "$f")"
done
grep -h 'image:' /tmp/aks-rendered/*.yaml
```

Expected: every `image:` line now names `<acrname>.azurecr.io/...:v1`, with no
line containing `<REGISTRY>` or `:latest`.

Apply broker and evaluation tier first, then the orchestrator, then the islands.
The islands gate on the orchestrator and connect to the broker on start-up.

```bash
kubectl apply -f /tmp/aks-rendered/aks-rabbitmq.yaml
kubectl apply -f /tmp/aks-rendered/aks-fitness-statefulset.yaml
kubectl apply -f /tmp/aks-rendered/aks-island-orchestrator.yaml
```

Expected: `deployment.apps/rabbitmq created`, the two fitness Services plus
`statefulset.apps/fitness created`, plus `deployment.apps/island-orchestrator
created` with its Service.

**Wait for the broker before the islands.** RabbitMQ takes roughly 55 s to boot
("Time to start RabbitMQ: 54771 ms"). The readiness probe in
`aks-rabbitmq.yaml` is a TCP connect to 5672, which tests the AMQP listener
itself. It covers the whole boot, so wait on the probe rather than
sleeping. (`rabbitmq-diagnostics ping` tests Erlang distribution rather than
AMQP, returning false negatives on a broker serving AMQP perfectly well. Do not
use it as the gate.)

```bash
kubectl wait --for=condition=Ready pod -l app=rabbitmq --timeout=300s
kubectl rollout status statefulset/fitness --timeout=300s
kubectl rollout status deploy/island-orchestrator --timeout=300s
```

Expected: `pod/rabbitmq-... condition met`, `statefulset rolling update complete
2 pods ready...`, `deployment "island-orchestrator" successfully rolled out`.

### 7. Verification cell (2-3 runs)

`aks-island-worker.yaml` is already set to `RUNS: "3"`, `ISLAND_COUNT: "2"`,
`replicas: 2`, `NPOP=500`, `PEAKS=100`.

```bash
kubectl apply -f /tmp/aks-rendered/aks-island-worker.yaml
kubectl get pods -o wide -w      # Ctrl-C once all islands are Running
```

Expected: `island-worker-0` and `island-worker-1` both `Running`, **both on the
same node**, shown by the `NODE` column in `-o wide`. Confirm it, because the
wall-time metric depends on it. If a pod sits `Pending`, read the reason:

```bash
kubectl get events --field-selector reason=FailedScheduling
```

Insufficient CPU means the ring does not fit. Drop to I=2 if you were at I=4.
**Do not raise the node count** (it breaks the single-node constraint) and do
not raise a limit.

Watch the runs complete:

```bash
kubectl logs -f island-worker-0
```

Expected per run: a gate line, then a `run <n>` line reporting generations,
best fitness `1.0000`, plus migrant counts. After the last run the container
prints its completion line and idles (`IDLE_AFTER_COMPLETE=1`) rather than
exiting, because a StatefulSet pod's restartPolicy is always `Always` and an
exit-0 container would replay every run.

Confirm the orchestrator aggregated the cell:

```bash
kubectl exec deploy/island-orchestrator -- python -c "
import json, urllib.request
d = json.load(urllib.request.urlopen('http://localhost:8080/island-cells'))
for k, v in d['cells'].items(): print(k, len(v['runs']), 'runs')"
```

Expected: `npop500_P100_islandI2 3 runs`.

### 8. Collect the results

```bash
ORCH=$(kubectl get pod -l app=island-orchestrator \
        -o jsonpath='{.items[0].metadata.name}')
kubectl exec $ORCH -- ls /app/results_multipod
mkdir -p ~/aks_multipod_results
kubectl cp "$ORCH:/app/results_multipod" ~/aks_multipod_results
ls -la ~/aks_multipod_results
python3 -c "import json;print(len(json.load(open('$HOME/aks_multipod_results/npop500_P100_islandI2_runs.json'))),'runs parse OK')"
```

Expected: four files (`_runs.json`, `_summary.json`, `_convergence.json`,
`_islands.json`) and `3 runs parse OK`.

The volume is an `emptyDir`. **Copy the results out before touching the cluster
or the pods**. A deleted pod takes them with it.

> Reminder, because this is the step where the temptation appears: the wall
> times in these files are deployability evidence. They were produced under
> reduced requests on a contended 4 vCPU node and must never be placed alongside
> the Stage A-E numbers.

### 9. Teardown

```bash
az group delete --name $RG --yes --no-wait
```

Deleting the resource group removes the cluster, the node pool, the registry and
the managed disks together. Confirm afterwards:

```bash
az group exists --name $RG      # expected: false (after a few minutes)
az aks list --output table      # expected: empty
```

---

## Troubleshooting

| Symptom | Cause | Action |
|---|---|---|
| Island pod `Pending` | ring does not fit the node's allocatable CPU | drop I=4 to I=2. Never add a node (breaks the single-node constraint) and never raise a limit. |
| `ImagePullBackOff` | ACR not attached, or `<REGISTRY>` unrendered | `az aks update --resource-group $RG --name $AKS --attach-acr $ACR`. Then re-check `grep image: /tmp/aks-rendered/*.yaml` |
| Islands log AMQP connection refused | applied before the broker was Ready | `kubectl wait --for=condition=Ready pod -l app=rabbitmq`, then `kubectl rollout restart statefulset/island-worker` |
| `kubectl cp` "cannot exec into a container in a completed pod" | container exited | only affects exited containers. The island pods idle by design, so copy before deleting anything |
| Islands never leave the start gate | `ISLAND_COUNT` does not match `replicas` | the ring waits for a member that will never arrive. Fix both together |
| Runs replay endlessly | `IDLE_AFTER_COMPLETE` unset | restore it. A StatefulSet always restarts an exit-0 container |
| Fitness pods `0/1` | probe on 50051 failing | `kubectl logs fitness-0`. Check the image tag is `:v1` |

## Cross-file invariants

Checked by `python3 deploy/k8s/aks/validate_aks.py`. The script takes an optional
directory argument, so a rendered copy can be checked before it is applied:

```bash
python3 deploy/k8s/aks/validate_aks.py            # the committed I=2 manifests
python3 deploy/k8s/aks/validate_aks.py --i4       # the committed I=4 manifests
python3 deploy/k8s/aks/validate_aks.py /tmp/aks-rendered   # after <REGISTRY> substitution
```

The two island-count variants are checked one at a time. Only one variant is ever
applied to a cluster. Summing both at once would double-count the fitness tier
and the island tier.

Both the committed I=2 set (1800m reserved) and the I=4 variant described above
(2200m reserved) have been checked and pass. The invariants:

* `aks-island-worker.yaml`: `spec.replicas` **==** `ISLAND_COUNT`
* `aks-fitness-statefulset.yaml`: `spec.replicas` **==** the island count
* both StatefulSets: `spec.serviceName` names a headless (`clusterIP: None`) Service in the same file
* `aks-island-orchestrator.yaml`: `ISLAND_OUTPUT_DIR` **==** the `volumeMounts.mountPath` of the `results` volume
* islands' `FITNESS_TARGET` resolves through the headless `fitness` Service and contains `{i}`
* no image tagged `:latest`, no unrendered `<REGISTRY>` at apply time
* sum of CPU requests <= 2.5 vCPU

## Teardown (repeated)

```bash
az group delete --name $RG --yes --no-wait
```

Then confirm with `az group exists --name $RG` returning `false`. Leaving an AKS cluster
and an ACR running is the expensive mistake. The deployability evidence is in
`~/aks_multipod_results`, not in the cluster.
