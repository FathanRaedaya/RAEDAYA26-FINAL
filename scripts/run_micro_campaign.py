"""One-command driver for the Phase 2 (microservices) experiment campaign.

Submits the E1 and E2 cells to a running Orchestrator over REST, polls each
experiment to completion, and writes the standard three files per cell,
the microservices architecture's counterpart to run_baseline.py and
run_islands.py. Imports no engine code; pure REST client.

Safety gates:
  1. The GA Worker's /health must report the fitness backend named by
     --expect-backend (grpc on a cluster, inprocess locally); mismatch aborts.
  2. Refuses to run if any target cell's output files already exist under
     --out, so existing datasets cannot be overwritten.

Usage:
  python scripts/run_micro_campaign.py --expect-backend inprocess --out results_new
  python scripts/run_micro_campaign.py --expect-backend grpc \
      --orchestrator http://<orchestrator-host>:8080 --out results_new
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import requests

# (population_size, peak_count); mirrors config.monolith_cells():
# E1 population sweep at P=100 plus the E2 peak-sweep extras at Npop=500,
# with the (500, 100) cell shared between the two sweeps.
E1_CELLS = [(100, 100), (250, 100), (500, 100), (1000, 100)]
E2_CELLS = [(500, 200), (500, 1000)]
CELLS = E1_CELLS + E2_CELLS

FILE_KINDS = ("runs", "summary", "convergence")


def label(npop: int, peaks: int) -> str:
    return f"npop{npop}_P{peaks}_microservices"


def fail(msg: str) -> None:
    print(f"ABORT: {msg}", file=sys.stderr)
    sys.exit(1)


def get_json(url: str, timeout: int = 15):
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def check_backend(args) -> None:
    """Gate 1: the worker must run the expected fitness backend."""
    try:
        orch_health = get_json(f"{args.orchestrator}/health")
    except Exception as e:
        fail(f"orchestrator not reachable at {args.orchestrator}: {e}")
    worker_url = args.worker_url or orch_health.get("worker_url")
    if not worker_url:
        fail("orchestrator /health did not report a worker_url; pass --worker-url")
    try:
        backend = get_json(f"{worker_url}/health").get("backend")
    except Exception as e:
        fail(f"worker /health not reachable at {worker_url}: {e}; if the "
             f"orchestrator-reported URL is cluster-internal, pass --worker-url")
    if backend != args.expect_backend:
        fail(f"worker fitness backend is '{backend}', expected "
             f"'{args.expect_backend}', refusing to submit (a mixed-backend "
             f"campaign is not a valid dataset)")
    print(f"worker backend '{backend}' matches --expect-backend; proceeding")


def check_no_existing_results(out: Path, cells) -> None:
    """Gate 2: never overwrite existing (possibly frozen) results."""
    existing = [out / f"{label(n, p)}_{kind}.json"
                for n, p in cells for kind in FILE_KINDS
                if (out / f"{label(n, p)}_{kind}.json").exists()]
    if existing:
        listing = "\n  ".join(str(f) for f in existing)
        fail(f"output files already exist (existing results are never "
             f"overwritten):\n  {listing}\npoint --out at a fresh directory")


def run_cell(args, out: Path, npop: int, peaks: int) -> None:
    cell = label(npop, peaks)
    spec = {"population_size": npop, "peak_count": peaks, "runs": args.runs,
            "metrics_interval": args.metrics_interval}
    if args.self_url:
        spec["self_url"] = args.self_url
    print(f"[{cell}] submitting {args.runs} runs")
    resp = requests.post(f"{args.orchestrator}/experiments", json=spec, timeout=30)
    resp.raise_for_status()
    eid = resp.json()["experiment_id"]

    deadline = time.time() + args.cell_timeout
    status, detail = None, {}
    while time.time() < deadline:
        time.sleep(args.poll_interval)
        try:
            detail = get_json(f"{args.orchestrator}/experiments/{eid}")
        except Exception:
            continue  # transient poll failure; keep waiting
        status = detail.get("status")
        print(f"[{cell}] {status}: {detail.get('completed_runs', 0)}/{args.runs} "
              f"runs", flush=True)
        if status in ("complete", "failed"):
            break
    if status != "complete":
        fail(f"[{cell}] experiment {eid} {status or 'timed out'}: "
             f"{detail.get('error', '')}")

    rows = get_json(f"{args.orchestrator}/experiments/{eid}/runs", timeout=60)
    slim = [{k: v for k, v in r.items() if k != "convergence"} for r in rows]
    convergence = {str(r["run_index"]): r.get("convergence", []) for r in rows}
    (out / f"{cell}_runs.json").write_text(json.dumps(slim, indent=2))
    (out / f"{cell}_summary.json").write_text(
        json.dumps(detail["summary"], indent=2))
    (out / f"{cell}_convergence.json").write_text(json.dumps(convergence))
    print(f"[{cell}] complete: {len(rows)} rows written to {out}")


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Drive the E1+E2 microservices campaign over REST.")
    ap.add_argument("--orchestrator", default="http://localhost:8080",
                    help="orchestrator base URL")
    ap.add_argument("--worker-url", default=None,
                    help="worker base URL for the /health backend gate "
                         "(default: worker_url from the orchestrator's /health)")
    ap.add_argument("--expect-backend", required=True,
                    choices=("grpc", "inprocess"),
                    help="fitness backend the worker must report before "
                         "anything is submitted")
    ap.add_argument("--runs", type=int, default=30,
                    help="independent runs per cell (30 = local convention)")
    ap.add_argument("--out", default="results",
                    help="output directory; refuses to run if target cell "
                         "files already exist there")
    ap.add_argument("--cells", nargs="*", metavar="npopX_PY",
                    help="subset of cells, e.g. npop500_P100 (default: all "
                         "E1+E2 cells)")
    ap.add_argument("--self-url", default=None,
                    help="orchestrator URL as seen by the worker, for the "
                         "metrics callback (e.g. http://orchestrator:8080)")
    ap.add_argument("--metrics-interval", type=int, default=100,
                    help="generations between streamed metric callbacks")
    ap.add_argument("--poll-interval", type=int, default=20)
    ap.add_argument("--cell-timeout", type=int, default=7200,
                    help="seconds to wait for one cell to complete")
    args = ap.parse_args()

    cells = CELLS
    if args.cells:
        wanted = set(args.cells)
        known = {f"npop{n}_P{p}": (n, p) for n, p in CELLS}
        unknown = wanted - set(known)
        if unknown:
            fail(f"unknown cells: {sorted(unknown)}; known: {sorted(known)}")
        cells = [known[w] for w in sorted(wanted)]

    check_backend(args)
    out = Path(args.out)
    check_no_existing_results(out, cells)
    out.mkdir(parents=True, exist_ok=True)

    for npop, peaks in cells:
        run_cell(args, out, npop, peaks)
    print(f"campaign complete: {len(cells)} cells -> {out}")


if __name__ == "__main__":
    main()
