import csv
import json
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def crash_worker(worker, packet_log):
    # Wait for a real task instead of guessing when to kill the worker.
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if worker.poll() is not None:
            raise RuntimeError("Worker 1 stopped before the test.")

        if packet_log.exists():
            with packet_log.open(newline="") as file:
                rows = list(csv.DictReader(file))

            # After five results, catch the next dispatch before its result.
            results = sum(row["msg_type"] == "TASK_RESULT" for row in rows)
            if results >= 5 and rows[-1]["msg_type"] == "TASK_DISPATCH":
                task_id = rows[-1]["task_id"]
                worker.kill()
                worker.wait()
                print(f"Killed Worker 1 during task {task_id}.", flush=True)
                return task_id

        time.sleep(0.001)

    raise RuntimeError("Could not catch Worker 1 with an unfinished task.")


def run_test():
    out = HERE / "results" / time.strftime("worker_crash_%Y%m%d_%H%M%S")
    server_dir = out / "server"
    server_dir.mkdir(parents=True)
    print("Results folder:", out, flush=True)

    # Use the same UDP server and clients as the baseline.
    server = subprocess.Popen([
        sys.executable, "rjdap_server.py", "--workers", "4", "--tasks", "1000",
        "--timeout", "0.5", "--log-dir", str(server_dir)
    ], cwd=HERE)
    clients = []

    try:
        time.sleep(0.5)
        if server.poll() is not None:
            raise RuntimeError("Server failed to start. Check UDP port 9999.")

        for i in range(1, 5):
            client = subprocess.Popen([
                sys.executable, "client.py", "--worker-id", str(i),
                "--name", f"client{i}", "--outdir", str(out)
            ], cwd=HERE)
            clients.append(client)

        task_id = crash_worker(clients[0], out / "client1_packets.csv")

        # The server handles the timeout and reassignment on its own.
        if server.wait(timeout=300) != 0:
            raise RuntimeError("Server stopped with an error.")
        for client in clients[1:]:
            if client.wait(timeout=45) != 0:
                raise RuntimeError("Another worker stopped with an error.")
    finally:
        # Close only the processes started by this test.
        for process in [server] + clients:
            if process.poll() is None:
                process.kill()
                process.wait()

    with (server_dir / "summary.json").open() as file:
        summary = json.load(file)

    # Check who actually finished Worker 1's interrupted task.
    with (server_dir / "tasks.csv").open(newline="") as file:
        tasks = list(csv.DictReader(file))

    completed = {row["task_id"] for row in tasks}
    recovered = False
    for row in tasks:
        if row["task_id"] == task_id:
            worker = row["worker_id"]
            print(f"Task {task_id} finished by Worker {worker} on attempt {row['attempts']}.")
            recovered = worker in ("2", "3", "4") and int(row["attempts"]) >= 2

    if (summary["tasks_completed"] == 1000 and len(tasks) == len(completed) == 1000
            and summary["reassigned_task_count"] >= 1 and recovered):
        print("PASS - All 1000 tasks completed and the interrupted task was reassigned.")
    else:
        sys.exit("FAIL - Could not verify completion and reassignment.")


if __name__ == "__main__":
    run_test()