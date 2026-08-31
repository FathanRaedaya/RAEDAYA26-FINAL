"""Tiny Prometheus query relay, executed inside the orchestrator pod.
argv: base64(promql), unix_time. Prints the result list as JSON."""
import base64
import json
import sys

import requests

expr = base64.b64decode(sys.argv[1]).decode()
r = requests.get("http://prometheus:9090/api/v1/query",
                 params={"query": expr, "time": sys.argv[2]}, timeout=20)
r.raise_for_status()
print(json.dumps(r.json()["data"]["result"]))
