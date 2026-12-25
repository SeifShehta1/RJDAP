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
code_dir = here

outdir = os.path.join(
    here,
    "results",
    "severe_loss_" + time.strftime("%Y%m%d_%H%M%S")
)

server_dir = os.path.join(outdir, "server")
os.makedirs(server_dir, exist_ok=True)

py = sys.executable

print("Starting RJDAP server...")

srv = subprocess.Popen([
    py, os.path.join(code_dir, "rjdap_server.py"),
    "--port", str(args.port),
    "--tasks", str(args.tasks),
    "--workers", str(args.clients),
    "--seed", str(args.seed),
    "--log-dir", server_dir
], cwd=code_dir)

time.sleep(0.5)

print("Starting RJDAP clients...")

clients = [
    subprocess.Popen([
        py, os.path.join(code_dir, "client.py"),
        "--port", str(args.port),
        "--name", "client%d" % i,
        "--worker-id", str(i),
        "--outdir", outdir
    ], cwd=code_dir)
    for i in range(1, args.clients + 1)
]

try:
    srv.wait(timeout=300)
except subprocess.TimeoutExpired:
    print("Server did not finish within 300 seconds.")
    srv.kill()
    srv.wait()

for c in clients:
    try:
        c.wait(timeout=60)
    except subprocess.TimeoutExpired:
        print("A client did not finish. Killing it.")
        c.kill()
        c.wait()

summary_path = os.path.join(server_dir, "summary.json")
tasks_path = os.path.join(server_dir, "tasks.csv")

if not os.path.exists(summary_path):
    print("FAIL: server produced no summary.json")
    print("Logs/CSVs in:", outdir)
    sys.exit(1)

with open(summary_path) as f:
    summary = json.load(f)

executed = 0

for path in sorted(glob.glob(
    os.path.join(outdir, "client*_summary.csv")
)):
    with open(path) as f:
        rows = list(csv.DictReader(f))
        if rows:
            executed += int(rows[0]["tasks_executed"])

completed_records = []

if os.path.exists(tasks_path):
    with open(tasks_path, newline="") as f:
        completed_records = list(csv.DictReader(f))

unique_task_ids = {
    row["task_id"] for row in completed_records
}

print("\n=== SEVERE LOSS RESULT ===")

for k, v in summary.items():
    print("  %-28s %s" % (k, v))

print("  %-28s %s" % ("unique_completed_task_ids",
                     len(unique_task_ids)))

print("  %-28s %s" % ("task_completion_records",
                     len(completed_records)))

ok = (
    summary["tasks_completed"] == args.tasks
    and len(unique_task_ids) == args.tasks
    and len(completed_records) == args.tasks
    and executed == args.tasks
)

print(
    "  PASS" if ok else "  FAIL",
    "(all logical tasks completed without duplicate result records)"
)

print("Logs/CSVs in:", outdir)

sys.exit(0 if ok else 1)