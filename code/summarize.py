import csv, json, sys
from pathlib import Path
from statistics import mean, median

scenario = sys.argv[1]
results = Path(sys.argv[2] if len(sys.argv) > 2 else "results")
data = {}

for run in results.glob(scenario + "_*/"):
    values = json.loads((run / "server/summary.json").read_text())
    clients = [next(csv.DictReader(f.open())) for f in run.glob("client*_summary.csv")]
    for key in ("worker_idle_time_ms", "compute_time_ms"):
        values[key] = mean(float(c[key]) for c in clients)
    for key in ("total_completion_time_s", "reassigned_task_count",
                "duplicate_results_dropped", "worker_idle_time_ms", "compute_time_ms"):
        data.setdefault(key, []).append(values[key])

def digits(key):
    return 1 if "ms" in key else 3

out = results / (scenario + "_stats.csv")
with out.open("w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["metric", "runs", "min", "median", "max"])
    for key, v in data.items():
        w.writerow([key, len(v)] + [round(x, digits(key)) for x in (min(v), median(v), max(v))])

print(out.read_text())