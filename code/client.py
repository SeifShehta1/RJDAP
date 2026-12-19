"""RJDAP compute node (client): join the hub, run tasks, return results reliably."""
import argparse
import csv
import os
import socket
import time

import rjdap_proto as P

# MODIFIED: 0.3s first-retry timeout (was 0.15s) so a 150ms delayed ACK doesn't trigger a retransmit every time
# resend an un-ACKed result after this many seconds (doubles on every retry)
ACK_TIMEOUT = 0.3
# ADDED: exponential back-off cap and retry limit so a client never retransmits forever
MAX_BACKOFF = 2.0
MAX_RETRIES = 6
# ADDED: heartbeat period when idle (was a hard-coded 1.0s); a worker the server marked "not alive"
# after a lost dispatch is revived by its next packet, so this must be short
HB_INTERVAL = 0.1
IDLE_LIMIT = 30      # give up if the server is silent this long


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9999)
    ap.add_argument("--name", default="client1")
    ap.add_argument("--worker-id", type=int, default=1)
    ap.add_argument("--outdir", default="results")
    args = ap.parse_args()

    server = (args.server, args.port)
    sockt = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    log = P.PacketLog(os.path.join(args.outdir, args.name + "_packets.csv"))

    def send(msgtype, worker_id=0, task_id=0, att=0, payload=b""):
        msg = P.pack(msgtype, worker_id, task_id, att, payload)
        sockt.sendto(msg, server)
        log.log("Transmitted", msgtype, server,
                worker_id, task_id, att, len(msg))

    def receive(timeout):
        """Return one valid message, or None on timeout / corrupt packet."""
        sockt.settimeout(timeout)
        try:
            data, peer = sockt.recvfrom(2048)
        except (socket.timeout, ConnectionResetError):
            return None
        m = P.unpack(data)
        if m:
            log.log("Recieved", m["type"], server, m["worker_id"],
                    m["task_id"], m["attempt"], len(data))
        return m

    # INIT: WORKER_JOIN -> JOIN_ACK (retry, since either packet may be lost)
    worker_id = None
    for _ in range(20):
        send(P.WORKER_JOIN, args.worker_id)
        m = receive(0.5)
        if m and m["type"] == P.JOIN_ACK:
            worker_id = m["worker_id"]
            break
    if worker_id is None:
        print("[%s] could not join server" % args.name)
        return
    print("[%s] joined as worker %d" % (args.name, worker_id))

    # DATA: TASK_DISPATCH -> compute -> TASK_RESULT -> ACK_RESULT
    cache = {}          # task_id -> result bytes (never recompute a task)
    # MODIFIED: was a single tuple. Now every un-ACKed result stays in this dict {task_id: [attempt, payload, retries]}
    # and is retransmitted until its ACK arrives (a new dispatch no longer silently drops an un-ACKed result)
    pending = {}
    executed = 0
    retransmissions = 0     # ADDED: counted for the loss/delay measurements
    compute_s = 0.0
    # MODIFIED: the clock starts at the FIRST DISPATCH, not at launch, so the idle time doesn't
    # include waiting for the other workers to join
    start = None
    last_heard = time.time()

    while time.time() - last_heard < IDLE_LIMIT:
        # MODIFIED: back-off timeout (doubles per retry, capped); idle -> short heartbeat interval
        if pending:
            wait = min(ACK_TIMEOUT * 2 ** max(v[2]
                       for v in pending.values()), MAX_BACKOFF)
        else:
            wait = HB_INTERVAL
        m = receive(wait)

        if m is None:                       # silence: retransmit or send heartbeat
            if pending:
                for tid in list(pending):
                    attempt, payload, retries = pending[tid]
                    # ADDED: give up after MAX_RETRIES (the server will reassign the task)
                    if retries >= MAX_RETRIES:
                        del pending[tid]
                        continue
                    pending[tid][2] += 1
                    retransmissions += 1
                    send(P.TASK_RESULT, worker_id, tid, attempt, payload)
            else:
                send(P.HEARTBEAT, worker_id)
            continue

        last_heard = time.time()
        if m["flags"] & P.FLAG_FIN:
            break
        # MODIFIED: ACK clears that task's entry (dict pop) instead of the single pending tuple
        if m["type"] == P.ACK_RESULT:
            pending.pop(m["task_id"], None)
        elif m["type"] == P.TASK_DISPATCH:
            if start is None:
                start = time.time()
            tid = m["task_id"]
            if tid not in cache:
                seed, lo, hi, difficulty = P.TASK_FMT.unpack(m["payload"])
                t0 = time.time()
                found, nonce = P.compute_task(seed, lo, hi, difficulty)
                compute_s += time.time() - t0
                cache[tid] = P.RESULT_FMT.pack(1 if found else 0, nonce)
                executed += 1
            pending[tid] = [m["attempt"], cache[tid], 0]
            send(P.TASK_RESULT, worker_id, tid, m["attempt"], cache[tid])

    total_s = time.time() - start if start else 0.0
    log.close()
    with open(os.path.join(args.outdir, args.name + "_summary.csv"), "w", newline="") as f:
        w = csv.writer(f)
        # ADDED: result_retransmissions column
        w.writerow(["worker_id", "tasks_executed", "compute_time_ms", "worker_idle_time_ms",
                    "result_retransmissions"])
        w.writerow([worker_id, executed, "%.1f" % (compute_s * 1000),
                    "%.1f" % ((total_s - compute_s) * 1000), retransmissions])
    print("[%s] finished: %d tasks, compute=%.0fms" %
          (args.name, executed, compute_s * 1000))


if __name__ == "__main__":
    main()
