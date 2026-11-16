"""Baseline (local, no impairment) scenario: 1 server + 4 clients, 1000 tasks.
Cross-platform (Linux/Windows). Usage: python run_baseline.py [--tasks 1000] [--clients 4]
"""
import argparse
import csv
import glob
import json
import os
import subprocess
import sys
import time

ap = argparse.ArgumentParser()
ap.add_argument("--tasks", type=int, default=1000)
ap.add_argument("--clients", type=int, default=4)
ap.add_argument("--port", type=int, default=9999)
ap.add_argument("--seed", type=int, default=2026)
args = ap.parse_args()

here = os.path.dirname(os.path.abspath(__file__))
outdir = os.path.join(here, "results", "baseline_" + time.strftime("%Y%m%d_%H%M%S"))
server_dir = os.path.join(outdir, "server")
os.makedirs(server_dir, exist_ok=True)
py = sys.executable

srv = subprocess.Popen([py, os.path.join(here, "rjdap_server.py"),
                        "--port", str(args.port),
                        "--tasks", str(args.tasks),
                        "--workers", str(args.clients),
                        "--seed", str(args.seed),
                        "--log-dir", server_dir], cwd=here)
time.sleep(0.5)
clients = [subprocess.Popen([py, os.path.join(here, "client.py"),
                             "--port", str(args.port),
                             "--name", "client%d" % i,
                             "--worker-id", str(i),
                             "--outdir", outdir], cwd=here)
           for i in range(1, args.clients + 1)]

try:
    srv.wait(timeout=300)
except subprocess.TimeoutExpired:
    print("Server did not finish within 300 s - killing it.")
    srv.kill()
    srv.wait()
for c in clients:
    try:
        c.wait(timeout=45)       # client IDLE_LIMIT is 30 s if the FIN is missed
    except subprocess.TimeoutExpired:
        c.kill()

summary_path = os.path.join(server_dir, "summary.json")
if not os.path.exists(summary_path):
    print("  FAIL: server produced no summary.json")
    sys.exit(1)
with open(summary_path) as f:
    summary = json.load(f)

# Sum the tasks each client actually computed (duplicate executions show up here).
executed = 0
for path in sorted(glob.glob(os.path.join(outdir, "client*_summary.csv"))):
    with open(path) as f:
        executed += int(list(csv.DictReader(f))[0]["tasks_executed"])

print("\n=== BASELINE RESULT ===")
for k, v in summary.items():
    print("  %-28s %s" % (k, v))
print("  %-28s %s" % ("tasks_executed_by_clients", executed))

ok = (summary["tasks_completed"] == args.tasks
      and summary["duplicate_results_dropped"] == 0
      and executed == args.tasks)
print("  PASS" if ok else "  FAIL", "(all tasks done, zero duplicate executions)")
print("  logs/CSVs in:", outdir)
sys.exit(0 if ok else 1)
