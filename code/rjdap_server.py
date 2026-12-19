import argparse
import csv
import json
import os
import socket
import time
from collections import deque

import rjdap_proto as P

p = argparse.ArgumentParser()
p.add_argument("--port", type=int, default=9999)
p.add_argument("--tasks", type=int, default=1000)
p.add_argument("--workers", type=int, default=4)
p.add_argument("--difficulty", type=int, default=14)
p.add_argument("--range-size", type=int, default=200000)
p.add_argument("--seed", type=int, default=2026)
p.add_argument("--log-dir", default="results/server")
# MODIFIED: 2.0s timeout gives workers more time under delayed ACK conditions
p.add_argument("--timeout", type=float, default=2.0)
args = p.parse_args()

os.makedirs(args.log_dir, exist_ok=True)
log = P.PacketLog(os.path.join(args.log_dir, "packets_server.csv"))

# ADDED: CSV log for task distribution metrics (deliverable requirement)
tasks_csv_file = open(os.path.join(args.log_dir, "tasks.csv"), "w", newline="")
tasks_writer = csv.writer(tasks_csv_file)
tasks_writer.writerow(["task_id", "worker_id", "attempts", "completion_time_s"])

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)     # DGRAM for UDP
sock.bind(("0.0.0.0", args.port))
# ADDED: Non-blocking poll interval (50ms) to periodically check task timeouts
sock.settimeout(0.05)

workers = {}
pending = deque(range(args.tasks))
done = {}
attempts = {}
# ADDED: Track active in-flight tasks {tid: {"wid": wid, "sent_at": timestamp}}
in_flight = {}
duplicates_dropped = 0      # Counter
reassigned_task_count = 0   # Counter for tasks reassigned after timeout
started = False             # Latches True once initial worker pool joins
start_time = None


def send(msg_type, wid, tid, attempt, payload, addr, flags=0):
    pkt = P.pack(msg_type, wid, tid, attempt, payload, flags)
    sock.sendto(pkt, addr)
    log.log("TX", msg_type, addr, wid, tid, attempt, len(pkt))      # TX means transmission.


def dispatch(wid):      # assigns a task to worker
    global start_time
    w = workers.get(wid)
    # MODIFIED: Skip dead/unresponsive workers (not w["alive"]) so crashed nodes don't re-grab tasks
    if w is None or not w["alive"] or w["task"] is not None or not pending or not started:
        return
    while pending:
        tid = pending.popleft()
        if tid not in done:
            break
    else:   
        return
    attempts[tid] = attempts.get(tid, 0) + 1
    w["task"] = tid
    now = time.time()
    if start_time is None:
        start_time = now
    in_flight[tid] = {"wid": wid, "sent_at": now}
    payload = P.TASK_FMT.pack(P.seed_for_task(tid, args.seed), 0,
                              args.range_size, args.difficulty)
    send(P.TASK_DISPATCH, wid, tid, attempts[tid], payload, w["addr"])


print("The server waiting for %d workers on port %d" % (args.workers, args.port))

while len(done) < args.tasks:
    # ADDED: Sweep in-flight tasks for timeouts and mark timed-out workers as not alive
    now = time.time()
    for tid, info in list(in_flight.items()):
        if now - info["sent_at"] > args.timeout:
            del in_flight[tid]
            old_wid = info["wid"]
            if old_wid in workers:
                workers[old_wid]["alive"] = False
                if workers[old_wid]["task"] == tid:
                    workers[old_wid]["task"] = None
            if tid not in done:
                reassigned_task_count += 1
                pending.appendleft(tid)

    # ADDED: Ensure any idle alive workers pick up newly available/reassigned tasks each tick
    for w in list(workers):
        dispatch(w)

    # ADDED: Catch socket.timeout and Windows ConnectionResetError (ICMP port unreachable on dead client)
    try:
        data, addr = sock.recvfrom(P.MAX_DATAGRAM)
    except (socket.timeout, ConnectionResetError):
        continue

    msg = P.unpack(data)
    if msg is None:
        continue
    wid, tid = msg["worker_id"], msg["task_id"]
    log.log("RX", msg["type"], addr, wid, tid, msg["attempt"], len(data))      # RX means Received.

    # ADDED: Any valid incoming packet proves the registered worker is alive
    if wid in workers:
        workers[wid]["alive"] = True

    if msg["type"] == P.WORKER_JOIN:
        w_entry = workers.setdefault(wid, {"addr": addr, "task": None, "alive": True})
        w_entry["addr"] = addr
        w_entry["alive"] = True
        send(P.JOIN_ACK, wid, 0, 0, b"", addr)
        if not started and len(workers) >= args.workers:
            started = True
        for w in list(workers):
            dispatch(w)

    elif wid not in workers:
        send(P.ERROR, wid, tid, msg["attempt"], b"unregistered worker", addr)

    elif msg["type"] == P.HEARTBEAT:
        send(P.HEARTBEAT, wid, tid, 0, b"", addr)

    elif msg["type"] == P.TASK_RESULT:
        # ADDED: Validate task_id bounds and payload size before unpacking
        if not (0 <= tid < args.tasks) or len(msg["payload"]) != P.RESULT_FMT.size:
            send(P.ERROR, wid, tid, msg["attempt"], b"invalid task or payload", addr)
            continue

        if tid in done:              # already registered: do not count again
            duplicates_dropped += 1
            status = P.ACK_DUPLICATE
        else:
            done[tid] = P.RESULT_FMT.unpack(msg["payload"])
            status = P.ACK_ACCEPTED

            try:
                pending.remove(tid)
            except ValueError:
                pass

            info = in_flight.pop(tid, None)
            
            elapsed = round(time.time() - info["sent_at"], 4) if info else 0.0
            # ADDED: Log accepted task distribution record to tasks.csv
            tasks_writer.writerow([tid, wid, attempts.get(tid, 1), elapsed])
            tasks_csv_file.flush()

        send(P.ACK_RESULT, wid, tid, msg["attempt"], bytes([status]), addr)
        # MODIFIED: Only clear task and dispatch next if this matches the worker's current active task
        if workers[wid]["task"] == tid:
            workers[wid]["task"] = None
            dispatch(wid)

    else:
        send(P.ERROR, wid, tid, msg["attempt"], b"unexpected message type", addr)

end_time = time.time()

# MODIFIED: Send FIN 5 times instead of 3 for higher reliability under packet loss
for _ in range(5):                   # tell workers there is no more work
    for wid, w in workers.items():
        send(P.TASK_DISPATCH, wid, 0, 0, b"", w["addr"], flags=P.FLAG_FIN)
    time.sleep(0.05)

summary = {
    "total_completion_time_s": round(end_time - start_time, 3) if start_time else 0.0,
    "tasks_completed": len(done),
    "duplicate_results_dropped": duplicates_dropped,
    "reassigned_task_count": reassigned_task_count,
    "seed": args.seed,
    "difficulty_bits": args.difficulty,
}
with open(os.path.join(args.log_dir, "summary.json"), "w") as f:
    json.dump(summary, f, indent=2)

tasks_csv_file.close()
log.close()
print(json.dumps(summary, indent=2))