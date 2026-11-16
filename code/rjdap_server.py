import argparse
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
args = p.parse_args()

log = P.PacketLog(os.path.join(args.log_dir, "packets_server.csv"))
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)     # DGRAM for UDP
sock.bind(("0.0.0.0", args.port))

workers = {}
pending = deque(range(args.tasks))
done = {}
attempts = {}
duplicates_dropped = 0      # Counter
start_time = None


def send(msg_type, wid, tid, attempt, payload, addr, flags=0):
    pkt = P.pack(msg_type, wid, tid, attempt, payload, flags)
    sock.sendto(pkt, addr)
    log.log("TX", msg_type, addr, wid, tid, attempt, len(pkt))      # TX means transmission.


def dispatch(wid):      # assigns a task to worker
    global start_time
    w = workers[wid]
    if w["task"] is not None or not pending or len(workers) < args.workers:
        return
    tid = pending.popleft()
    attempts[tid] = attempts.get(tid, 0) + 1
    w["task"] = tid
    if start_time is None:
        start_time = time.time()
    payload = P.TASK_FMT.pack(P.seed_for_task(tid, args.seed), 0,
                              args.range_size, args.difficulty)
    send(P.TASK_DISPATCH, wid, tid, attempts[tid], payload, w["addr"])


print("The server waiting for %d workers on port %d" % (args.workers, args.port))

while len(done) < args.tasks:
    data, addr = sock.recvfrom(P.MAX_DATAGRAM)
    msg = P.unpack(data)
    if msg is None:
        continue
    wid, tid = msg["worker_id"], msg["task_id"]
    log.log("RX", msg["type"], addr, wid, tid, msg["attempt"], len(data))      # RX means Received.

    if msg["type"] == P.WORKER_JOIN:
        workers.setdefault(wid, {"addr": addr, "task": None})["addr"] = addr
        send(P.JOIN_ACK, wid, 0, 0, b"", addr)
        for w in list(workers):
            dispatch(w)

    elif msg["type"] == P.HEARTBEAT and wid in workers:
        send(P.HEARTBEAT, wid, tid, 0, b"", addr)

    elif msg["type"] == P.TASK_RESULT and wid in workers:
        if tid in done:              # already registered: do not count again
            duplicates_dropped += 1
            status = P.ACK_DUPLICATE
        else:
            done[tid] = P.RESULT_FMT.unpack(msg["payload"])
            status = P.ACK_ACCEPTED
        send(P.ACK_RESULT, wid, tid, msg["attempt"], bytes([status]), addr)
        workers[wid]["task"] = None
        dispatch(wid)

end_time = time.time()

for _ in range(3):                   # tell workers there is no more work
    for wid, w in workers.items():
        send(P.TASK_DISPATCH, wid, 0, 0, b"", w["addr"], flags=P.FLAG_FIN)
    time.sleep(0.05)

summary = {
    "total_completion_time_s": round(end_time - start_time, 3),
    "tasks_completed": len(done),
    "duplicate_results_dropped": duplicates_dropped,
    "reassigned_task_count": 0,
    "seed": args.seed,
    "difficulty_bits": args.difficulty,
}
with open(os.path.join(args.log_dir, "summary.json"), "w") as f:
    json.dump(summary, f, indent=2)
log.close()
print(json.dumps(summary, indent=2))
