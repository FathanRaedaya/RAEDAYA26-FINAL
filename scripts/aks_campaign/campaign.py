"""AKS calibration campaign driver (run 2026-07-25). Sequential cells, gRPC
health gates, Prometheus cell-window stamping, pull-back to results_aks/.
This is the script that populated cpu_utilisation_pct / memory_mb_prometheus
in results_aks/ (see prom_window). Kept verbatim for provenance: the
environment-specific values below (orchestrator IP, node name, ACR images)
belong to the deleted cluster and will not resolve."""
import base64
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from statistics import median

K = os.environ.get("KUBECTL", "kubectl")
REPO = os.environ.get(
    "REPO_DIR",
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
OUT = os.path.join(REPO, "results_aks")
LOG = os.path.join(REPO, "aks_campaign_log.md")  # output; created on first write
ORCH = "http://20.215.81.4:8080"
SCRATCH = "/path/to/local/scratch"  # machine-local staging dir (not preserved)
D_NODE = "aks-nodepool1-38426376-vmss000000"

sys.path.insert(0, REPO)
from regenerate_summaries import build_summary  # noqa: E402

import requests  # noqa: E402  (venv has it)


def log(msg):
    with open(LOG, "a") as f:
        f.write(f"- `{datetime.now():%Y-%m-%d %H:%M:%S}` {msg}\n")


def sh(args, inp=None, timeout=300, check=True):
    r = subprocess.run(args, input=inp, capture_output=True, text=True,
                       timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args[:4])}...: {r.stderr.strip()[:400]}")
    return r.stdout


def kexec(*cmd, timeout=120):
    return sh([K, "exec", "deployment/orchestrator", "--", *cmd],
              timeout=timeout)


def worker_backend():
    out = kexec("python", "-c",
                "import requests;"
                "print(requests.get('http://ga-worker:8081/health',timeout=5)"
                ".json()['backend'])")
    return out.strip()


def scale_worker(n):
    sh([K, "scale", "deployment/ga-worker", f"--replicas={n}"])
    if n > 0:
        sh([K, "rollout", "status", "deployment/ga-worker", "--timeout=300s"],
           timeout=320)
        b = worker_backend()
        if b != "grpc":
            raise RuntimeError(f"worker backend is '{b}', not grpc; "
                               f"aborting (in-process fallback would "
                               f"invalidate the campaign)")
    else:
        deadline = time.time() + 300
        while time.time() < deadline:
            pods = sh([K, "get", "pods", "-l", "app=ga-worker",
                       "--no-headers"], check=False)
            if not pods.strip():
                return
            time.sleep(5)
        raise RuntimeError("worker pods did not terminate")


def prom_window(pattern, t0, t1):
    dur = max(30, int(t1 - t0))
    cpu_e = (f'sum(rate(container_cpu_usage_seconds_total{{pod=~"{pattern}",'
             f'container!="",container!="POD"}}[{dur}s]))*100')
    mem_e = (f'max(max_over_time(container_memory_working_set_bytes{{'
             f'pod=~"{pattern}",container!="",container!="POD"}}[{dur}s]))'
             f'/1048576')
    vals = []
    for e in (cpu_e, mem_e):
        b64 = base64.b64encode(e.encode()).decode()
        res = json.loads(kexec("python", "/tmp/prom_q.py", b64, str(int(t1))))
        vals.append(float(res[0]["value"][1]) if res else None)
    return vals[0], vals[1]


def stamp(rows, cpu, mem):
    for r in rows:
        r["cpu_utilisation_pct"] = cpu
        r["memory_mb_prometheus"] = mem


def write_cell(label, rows, convergence):
    os.makedirs(OUT, exist_ok=True)
    slim = [{k: v for k, v in r.items() if k != "convergence"} for r in rows]
    with open(f"{OUT}/{label}_runs.json", "w") as f:
        json.dump(slim, f, indent=2)
    with open(f"{OUT}/{label}_summary.json", "w") as f:
        json.dump(build_summary(slim), f, indent=2)
    with open(f"{OUT}/{label}_convergence.json", "w") as f:
        json.dump(convergence, f)


def report(label, rows, cpu, mem):
    wall = median(r["wall_time_s"] for r in rows)
    succ = sum(1 for r in rows if r["optimum_reached"]) / len(rows)
    lat = [r.get("grpc_latency_mean_ms") for r in rows]
    lat = [x for x in lat if x is not None]
    lat_s = f"{sum(lat) / len(lat):.3f}ms" if lat else "n/a"
    cpu_s = f"{cpu:.1f}%" if cpu is not None else "NULL(!)"
    mem_s = f"{mem:.0f}MB" if mem is not None else "NULL(!)"
    log(f"[campaign] {label}: {len(rows)} runs, wall median {wall:.2f}s, "
        f"grpc latency {lat_s}, cpu {cpu_s}, mem {mem_s}, success {succ:.0%}")
    if len(rows) != 15:
        log(f"[campaign] **ANOMALY** {label}: expected 15 rows, got {len(rows)}")
    if cpu is None or mem is None:
        log(f"[campaign] **ANOMALY** {label}: Prometheus fields null")


JOB_TMPL = """apiVersion: batch/v1
kind: Job
metadata:
  name: {name}
spec:
  backoffLimit: 0
  template:
    metadata:
      labels: {{app: {name}}}
    spec:
      restartPolicy: Never
      nodeSelector: {{kubernetes.io/hostname: {node}}}
      containers:
        - name: main
          image: {image}
          command: ["/bin/sh", "-c", {cmd}]
          resources:
            requests: {{cpu: "1", memory: "{mem_req}"}}
            limits:   {{cpu: "2", memory: "{mem_lim}"}}
{volume_block}"""


def run_job_cell(name, image, run_cmd, files, pattern, mem_req="512Mi",
                 mem_lim="1Gi", volume_block="", timeout=5400):
    cmd_json = json.dumps(f"{run_cmd} && sleep 7200")
    spec = JOB_TMPL.format(name=name, node=D_NODE, image=image, cmd=cmd_json,
                           mem_req=mem_req, mem_lim=mem_lim,
                           volume_block=volume_block)
    t0 = time.time()
    sh([K, "apply", "-f", "-"], inp=spec)
    sh([K, "wait", "--for=condition=Ready", "pod", "-l", f"job-name={name}",
        "--timeout=600s"], timeout=620)
    marker = files[0]
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = subprocess.run([K, "exec", f"job/{name}", "--", "test", "-f",
                            marker], capture_output=True)
        if r.returncode == 0:
            break
        time.sleep(30)
    else:
        tail = sh([K, "logs", f"job/{name}", "--tail=15"], check=False)
        sh([K, "delete", "job", name, "--ignore-not-found"], check=False)
        raise RuntimeError(f"timeout waiting for {marker}; logs: {tail[-400:]}")
    t1 = time.time()
    data = {}
    for f in files:
        data[f] = kexec_job(name, f)
    sh([K, "delete", "job", name, "--ignore-not-found"], check=False)
    cpu, mem = prom_window(pattern, t0, t1)
    return data, cpu, mem


def kexec_job(name, path):
    return sh([K, "exec", f"job/{name}", "--", "cat", path], timeout=180)


def monolith_cell(peaks):
    label = f"npop500_P{peaks}"
    log(f"[campaign] starting monolith cell {label} (Job on {D_NODE})")
    scale_worker(0)
    files = [f"/results/{label}_summary.json", f"/results/{label}_runs.json",
             f"/results/{label}_convergence.json"]
    name = f"mono-p{peaks}"
    run_cmd = (f"mkdir -p /results && python run_baseline.py --npop 500 "
               f"--peaks {peaks} --runs 15 --out /results")
    data, cpu, mem = run_job_cell(name, IMG_MONO, run_cmd, files,
                                  f"{name}.*", timeout=5400)
    rows = json.loads(data[files[1]])
    stamp(rows, cpu, mem)
    conv = json.loads(data[files[2]])
    write_cell(label, [dict(r, convergence=None) for r in rows], conv)
    # rows already slim (runs.json has no convergence); rewrite cleanly:
    with open(f"{OUT}/{label}_runs.json", "w") as f:
        json.dump(rows, f, indent=2)
    with open(f"{OUT}/{label}_summary.json", "w") as f:
        json.dump(build_summary(rows), f, indent=2)
    report(label, rows, cpu, mem)


def micro_cell(peaks):
    label = f"npop500_P{peaks}_microservices"
    log(f"[campaign] starting microservices cell {label} (backend gate)")
    scale_worker(1)  # includes grpc health gate
    t0 = time.time()
    resp = requests.post(f"{ORCH}/experiments", json={
        "population_size": 500, "peak_count": peaks, "runs": 15,
        "metrics_interval": 100, "self_url": "http://orchestrator:8080"},
        timeout=30)
    resp.raise_for_status()
    eid = resp.json()["experiment_id"]
    deadline = time.time() + 7200
    status = None
    while time.time() < deadline:
        time.sleep(20)
        try:
            d = requests.get(f"{ORCH}/experiments/{eid}", timeout=15).json()
        except Exception:
            continue
        status = d.get("status")
        if status in ("complete", "failed"):
            break
    if status != "complete":
        raise RuntimeError(f"experiment {eid}: {status or 'timeout'} "
                           f"{d.get('error', '')}")
    t1 = time.time()
    rows = requests.get(f"{ORCH}/experiments/{eid}/runs", timeout=60).json()
    cpu, mem = prom_window("ga-worker.*", t0, t1)
    fcpu, fmem = prom_window("fitness-service.*", t0, t1)
    log(f"[campaign] {label}: fitness pods cpu {fcpu:.1f}% mem {fmem:.0f}MB "
        f"(worker stamped in rows)" if fcpu is not None else
        f"[campaign] {label}: fitness prom null")
    conv = {str(r["run_index"]): r.get("convergence", []) for r in rows}
    stamp(rows, cpu, mem)
    write_cell(label, rows, conv)
    report(label, [dict(r) for r in rows], cpu, mem)


def island_cell(islands):
    label = f"npop500_P100_islandI{islands}"
    log(f"[campaign] starting island cell {label} (RabbitMQ over network, "
        f"gRPC fitness; single-pod caveat logged)")
    scale_worker(0)
    files = [f"/results/{label}_summary.json", f"/results/{label}_runs.json",
             f"/results/{label}_convergence.json"]
    name = f"island-i{islands}"
    volume_block = ("          volumeMounts:\n"
                    "            - {name: src, mountPath: /mnt/src}\n"
                    "      volumes:\n"
                    "        - name: src\n"
                    "          configMap: {name: island-src}\n")
    run_cmd = (f"cp /mnt/src/*.py /app/ && mkdir -p /results && "
               f"python run_islands.py --islands {islands} --npop 500 "
               f"--peaks 100 --runs 15 --fitness grpc "
               f"--fitness-target fitness-service:50051 --broker rabbitmq "
               f"--rabbit-host rabbitmq --out /results")
    data, cpu, mem = run_job_cell(name, IMG_WORKER, run_cmd, files,
                                  f"{name}.*", mem_req="1Gi", mem_lim="2Gi",
                                  volume_block=volume_block, timeout=5400)
    rows = json.loads(data[files[1]])
    stamp(rows, cpu, mem)
    conv = json.loads(data[files[2]])
    with open(f"{OUT}/{label}_runs.json", "w") as f:
        json.dump(rows, f, indent=2)
    summ = build_summary(rows)
    summ["island_count"] = islands
    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/{label}_summary.json", "w") as f:
        json.dump(summ, f, indent=2)
    with open(f"{OUT}/{label}_convergence.json", "w") as f:
        json.dump(conv, f)
    report(label, rows, cpu, mem)


IMG_MONO = "gadissacr2964.azurecr.io/ga-monolith:latest"
IMG_WORKER = "gadissacr2964.azurecr.io/ga-worker:latest"


def main():
    os.makedirs(OUT, exist_ok=True)
    log("[campaign] **Step 4 execution started**")

    # one-time setup: prom_q relay + island source configmap (unmodified files)
    pod = sh([K, "get", "pods", "-l", "app=orchestrator",
              "-o", "jsonpath={.items[0].metadata.name}"]).strip()
    sh([K, "cp", f"{SCRATCH}/prom_q.py", f"default/{pod}:/tmp/prom_q.py"])
    sh([K, "delete", "configmap", "island-src", "--ignore-not-found"],
       check=False)
    sh([K, "create", "configmap", "island-src",
        f"--from-file={REPO}/run_islands.py",
        f"--from-file={REPO}/regenerate_summaries.py"])

    cells = [
        ("mono-P100", lambda: monolith_cell(100)),
        ("micro-P100", lambda: micro_cell(100)),
        ("island-I4", lambda: island_cell(4)),
        ("mono-P1000", lambda: monolith_cell(1000)),
        ("micro-P1000", lambda: micro_cell(1000)),
        ("island-I8", lambda: island_cell(8)),
    ]
    failures = []
    for cname, fn in cells:
        try:
            fn()
        except Exception as e:
            failures.append(cname)
            log(f"[campaign] **CELL FAILED** {cname}: {str(e)[:300]}; "
                f"continuing to next cell")
    # restore steady state
    try:
        scale_worker(1)
    except Exception as e:
        log(f"[campaign] warning: worker restore failed: {str(e)[:200]}")
    log(f"[campaign] **Step 4 finished**: {len(cells) - len(failures)}/"
        f"{len(cells)} cells complete"
        + (f"; FAILED: {', '.join(failures)}" if failures else ""))
    print(f"CAMPAIGN DONE: {len(cells) - len(failures)}/{len(cells)} cells"
          + (f" (failed: {', '.join(failures)})" if failures else ""))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
