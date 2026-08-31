# scripts/aks_campaign: AKS campaign tooling

The tooling that produced `results_aks/`. The
environment-specific values inside (orchestrator public IP, node names, ACR
image tags, workstation paths) belong to a cluster that has since been
deleted, so they will not resolve. Because nothing here is rewritten,
`campaign.py` still pins `IMG_MONO` and `IMG_WORKER` to `:latest`, which
`deploy/k8s/aks/AKS_MULTIPOD.md` rules out for the manifests. The tags are held
deliberately as a record of what ran.

## Files

- **`campaign.py`**: the campaign driver, run from the workstation with
  `kubectl` access to the cluster. It executed the six AKS cells
  sequentially:
  - **monolith P=100 / P=1000** as Kubernetes Jobs pinned to the
    measurement node, running `run_baseline.py --runs 15` inside the
    container, with the GA Worker deployment scaled to 0 so nothing else
    ran on the node.
  - **microservices P=100 / P=1000** by submitting an experiment to the
    Orchestrator over REST and polling to completion. Submission was gated
    on the GA Worker's `/health` reporting `backend: grpc`, so an
    in-process fallback could not silently invalidate the campaign.
  - **island I=4 / I=8** as Jobs running `run_islands.py --fitness grpc
    --broker rabbitmq`, with RabbitMQ migration and gRPC fitness both over
    the cluster network.

  After each cell it queried Prometheus over the cell's wall-clock window, stamped the two resulting values onto the run rows, then
  wrote the standard three JSON files into `results_aks/`.
- **`prom_q.py`**: a tiny Prometheus query relay. Prometheus was not
  exposed outside the cluster, so this script was copied into the
  orchestrator pod and invoked via `kubectl exec`. It takes a
  base64-encoded PromQL expression and a unix timestamp, queries
  `http://prometheus:9090/api/v1/query`, then prints the result as JSON.
- **`prometheus.yaml`**: the Prometheus deployment used for resource
  measurement. A single replica of `prom/prometheus:v2.53.0` on the
  auxiliary (coordination) node pool scraping the kubelet cAdvisor endpoints (per-pod CPU/memory)
  every 5 s with 1-day retention, plus the ServiceAccount and RBAC needed
  to read node metrics.

## Measurement granularity

`cpu_utilisation_pct` and `memory_mb_prometheus` in `results_aks/*_runs.json`
are one aggregate value per architecture per cell, not per-run and not
per-generation. After a cell's 15 runs finished, `campaign.py` evaluated two
instant queries over the cell's whole wall-clock window `[t0, t1]`:

- CPU: `sum(rate(container_cpu_usage_seconds_total{pod=~"<pattern>"}[<t1-t0>s])) * 100`,
  the mean CPU rate of the matching pods across the window, in percent.
- memory: `max(max_over_time(container_memory_working_set_bytes{...}[<t1-t0>s])) / 1048576`,
  the peak working set across the window, in MiB.

Both numbers were then stamped onto every one of that cell's 15 run rows,
which is why all 15 rows in a cell carry identical values. Per-run and
per-generation resource variation within a cell was not captured. For the
microservices cells the stamped pattern is the GA Worker pods. The Fitness
Service pods were queried over the same window but not stamped into the rows.
