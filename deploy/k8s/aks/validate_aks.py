"""Parse-and-invariant check for the AKS deployability manifests.

Run:  python3 deploy/k8s/aks/validate_aks.py            # I=2 variant (default)
      python3 deploy/k8s/aks/validate_aks.py --i4      # I=4 variant
      python3 deploy/k8s/aks/validate_aks.py <dir>     # a rendered copy

This does not contact any cluster and issues no az or kubectl command. It parses
the YAML and asserts the cross-file invariants that a mismatch would otherwise
turn into a silently hung ring or an unschedulable pod.

The directory holds two mutually exclusive island-count variants: the files
carrying an -i4 suffix, and the I=2 files they stand in for. Only one variant is
ever applied, so exactly one is validated per invocation. Summing the directory
whole would double-count the fitness and island tiers and report a CPU
overcommit that no real deployment would hit.
"""
import glob
import os
import sys

import yaml

# Defaults to this directory; a positional argument points it at a rendered copy
# (e.g. the output of the <REGISTRY> substitution). --i4 selects the I=4 variant.
WANT_I4 = "--i4" in sys.argv
_args = [a for a in sys.argv[1:] if not a.startswith("--")]
HERE = _args[0] if _args else os.path.dirname(os.path.abspath(__file__))
CPU_BUDGET_MILLI = 2500  # ~usable vCPU on a 4 vCPU student-quota node

problems: list[str] = []
notes: list[str] = []


def milli(cpu: str) -> int:
    cpu = str(cpu)
    return int(cpu[:-1]) if cpu.endswith("m") else int(float(cpu) * 1000)


def containers(doc):
    return doc.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])


def env_of(container):
    return {e["name"]: e["value"] for e in container.get("env", []) if "value" in e}


paths = sorted(glob.glob(os.path.join(HERE, "aks-*.yaml")))

# Keep one variant only. An -i4 file supersedes the same-named file without the
# suffix, so selecting a variant means dropping the other side of every pair.
_i4 = {os.path.basename(p) for p in paths if "-i4." in os.path.basename(p)}
_superseded = {n.replace("-i4.", ".") for n in _i4}
_drop = _superseded if WANT_I4 else _i4
paths = [p for p in paths if os.path.basename(p) not in _drop]
VARIANT = "I=4" if WANT_I4 else "I=2"

docs = {}
for path in paths:
    name = os.path.basename(path)
    try:
        docs[name] = [d for d in yaml.safe_load_all(open(path)) if d]
    except Exception as exc:  # a parse failure is the first thing to catch
        problems.append(f"{name}: YAML PARSE FAILURE: {exc}")

if problems:
    print("\n".join(problems))
    sys.exit(1)

print(f"validating the {VARIANT} variant\nparsed {len(docs)} manifest files:")
for name, ds in docs.items():
    print(f"  {name}: {len(ds)} document(s) -- "
          + ", ".join(f"{d['kind']}/{d['metadata']['name']}" for d in ds))

by_kind = {}
for name, ds in docs.items():
    for d in ds:
        by_kind.setdefault(d["kind"], []).append((name, d))

# --- headless services -------------------------------------------------------
headless = {d["metadata"]["name"]
            for _, d in by_kind.get("Service", [])
            if d.get("spec", {}).get("clusterIP") == "None"}
notes.append(f"headless Services: {sorted(headless) or 'none'}")

# --- StatefulSet invariants --------------------------------------------------
replicas = {}
for name, d in by_kind.get("StatefulSet", []):
    sts = d["metadata"]["name"]
    replicas[sts] = d["spec"]["replicas"]
    svc = d["spec"].get("serviceName")
    if svc not in headless:
        problems.append(
            f"{name}: StatefulSet/{sts} serviceName '{svc}' is not a headless "
            f"Service defined in these manifests (stable pod DNS would not exist)")
    else:
        notes.append(f"StatefulSet/{sts}: serviceName '{svc}' is headless OK")

# --- ISLAND_COUNT == island replicas ----------------------------------------
island_count = None
for name, d in by_kind.get("StatefulSet", []):
    if d["metadata"]["name"] != "island-worker":
        continue
    for c in containers(d):
        env = env_of(c)
        island_count = int(env.get("ISLAND_COUNT", -1))
        if island_count != d["spec"]["replicas"]:
            problems.append(
                f"{name}: ISLAND_COUNT={island_count} != replicas="
                f"{d['spec']['replicas']} (the ring would wait for a member "
                f"that never arrives)")
        else:
            notes.append(f"island-worker: ISLAND_COUNT == replicas == {island_count} OK")
        ft = env.get("FITNESS_TARGET", "")
        if "{i}" not in ft:
            problems.append(f"{name}: FITNESS_TARGET '{ft}' has no '{{i}}' -- every "
                            f"island would target one replica (channel pinning)")
        elif not ft.startswith("fitness-{i}.fitness"):
            problems.append(f"{name}: FITNESS_TARGET '{ft}' does not address the "
                            f"headless fitness Service by stable ordinal DNS")
        else:
            notes.append(f"island-worker: FITNESS_TARGET '{ft}' OK")
        for required in ("IDLE_AFTER_COMPLETE", "ISLAND_COUNT", "RABBIT_HOST",
                         "ORCHESTRATOR_URL", "RUNS", "NPOP", "PEAKS"):
            if required not in env:
                problems.append(f"{name}: island container missing env {required}")

# --- fitness replicas == island count ---------------------------------------
if island_count is not None and "fitness" in replicas:
    if replicas["fitness"] != island_count:
        problems.append(
            f"fitness replicas={replicas['fitness']} != island count={island_count} "
            f"(the policy is one dedicated fitness replica per island)")
    else:
        notes.append(f"fitness replicas == island count == {island_count} OK")

# --- single-node constraint --------------------------------------------------
for name, d in by_kind.get("StatefulSet", []):
    if d["metadata"]["name"] != "island-worker":
        continue
    aff = (d["spec"]["template"]["spec"].get("affinity", {})
           .get("podAffinity", {})
           .get("requiredDuringSchedulingIgnoredDuringExecution", []))
    keys = [t.get("topologyKey") for t in aff]
    if "kubernetes.io/hostname" not in keys:
        problems.append(f"{name}: island pods are not pinned to one node -- wall "
                        f"time would mix machine clocks")
    else:
        notes.append("island-worker: single-node podAffinity present OK")

# --- orchestrator output dir == mounted volume -------------------------------
for name, d in by_kind.get("Deployment", []):
    if d["metadata"]["name"] != "island-orchestrator":
        continue
    for c in containers(d):
        env = env_of(c)
        mounts = {m["name"]: m["mountPath"] for m in c.get("volumeMounts", [])}
        out = env.get("ISLAND_OUTPUT_DIR")
        if out not in mounts.values():
            problems.append(f"{name}: ISLAND_OUTPUT_DIR={out} is not a mounted "
                            f"volume path {sorted(mounts.values())} -- results "
                            f"would be written into the container filesystem")
        else:
            notes.append(f"island-orchestrator: ISLAND_OUTPUT_DIR {out} is mounted OK")
        if env.get("OUTPUT_DIR") != out:
            problems.append(f"{name}: OUTPUT_DIR != ISLAND_OUTPUT_DIR")

# --- images ------------------------------------------------------------------
images = []
for kind in ("Deployment", "StatefulSet"):
    for name, d in by_kind.get(kind, []):
        for c in containers(d):
            images.append((name, c["image"]))
for name, img in images:
    if img.endswith(":latest") or ":" not in img.rsplit("/", 1)[-1]:
        problems.append(f"{name}: image '{img}' is :latest or untagged -- pulls "
                        f"are not reproducible")
notes.append("images: " + ", ".join(sorted({i for _, i in images})))
unrendered = sorted({i for _, i in images if "<REGISTRY>" in i})
notes.append(f"placeholders present as committed (rendered at apply time): {unrendered}")

# --- CPU request budget ------------------------------------------------------
total = 0
lines = []
for kind in ("Deployment", "StatefulSet"):
    for name, d in by_kind.get(kind, []):
        n = d["spec"].get("replicas", 1)
        for c in containers(d):
            req = c.get("resources", {}).get("requests", {}).get("cpu")
            lim = c.get("resources", {}).get("limits", {}).get("cpu")
            if req is None:
                problems.append(f"{name}: container {c['name']} has no CPU request")
                continue
            total += milli(req) * n
            lines.append(f"    {d['metadata']['name']:<22} x{n}  request {req:>6}"
                         f"   limit {lim:>6}")
print("\nCPU reservations:")
print("\n".join(lines))
print(f"    {'TOTAL requested':<22}      {total} m  (budget {CPU_BUDGET_MILLI} m)")
if total > CPU_BUDGET_MILLI:
    problems.append(f"CPU requests total {total}m exceeds the ~{CPU_BUDGET_MILLI}m "
                    f"usable on a 4 vCPU node -- pods would sit Pending")
else:
    notes.append(f"CPU requests total {total}m <= {CPU_BUDGET_MILLI}m budget OK")

print("\nchecks:")
for n in notes:
    print(f"  - {n}")

print()
if problems:
    print(f"FAILED: {len(problems)} problem(s)")
    for p in problems:
        print(f"  !! {p}")
    sys.exit(1)
print("ALL INVARIANTS PASS")
print("NOTE: these manifests are a deployability artefact. Timings produced "
      "under them are not comparable with Stage A-E results.")
