"""RJDAP compute node (client): join the hub, run tasks, return results reliably."""
import argparse
import csv
import os
import socket
import time

import rjdap_proto as P

ACK_TIMEOUT = 0.15   # resend an un-ACKed result after this many seconds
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
        log.log("Transmitted", msgtype, server, worker_id, task_id, att, len(msg))

    def receive(timeout):
        """Return one valid message, or None on timeout / corrupt packet."""
        sockt.settimeout(timeout)
        try:
            data, peer = sockt.recvfrom(2048)
        except (socket.timeout, ConnectionResetError):
            return None
        m = P.unpack(data)
        if m:
            log.log("Recieved", m["type"], server, m["worker_id"], m["task_id"], m["attempt"], len(data))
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
    pending = None      # (task_id, attempt, payload) still waiting for its ACK
    executed = 0
    compute_s = 0.0
    start = last_heard = time.time()

    while time.time() - last_heard < IDLE_LIMIT:
        m = receive(ACK_TIMEOUT if pending else 1.0)

        if m is None:                       # silence: retransmit or send heartbeat
            if pending:
                send(P.TASK_RESULT, worker_id, *pending)
            else:
                send(P.HEARTBEAT, worker_id)
            continue

        last_heard = time.time()
        if m["flags"] & P.FLAG_FIN:
            break
        if m["type"] == P.ACK_RESULT and pending and m["task_id"] == pending[0]:
            pending = None
        elif m["type"] == P.TASK_DISPATCH:
            tid = m["task_id"]
            if tid not in cache:
                seed, lo, hi, difficulty = P.TASK_FMT.unpack(m["payload"])
                t0 = time.time()
                found, nonce = P.compute_task(seed, lo, hi, difficulty)
                compute_s += time.time() - t0
                cache[tid] = P.RESULT_FMT.pack(1 if found else 0, nonce)
                executed += 1
            pending = (tid, m["attempt"], cache[tid])
            send(P.TASK_RESULT, worker_id, *pending)

    total_s = time.time() - start
    log.close()
    with open(os.path.join(args.outdir, args.name + "_summary.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["worker_id", "tasks_executed", "compute_time_ms", "worker_idle_time_ms"])
        w.writerow([worker_id, executed, "%.1f" % (compute_s * 1000),
                    "%.1f" % ((total_s - compute_s) * 1000)])
    print("[%s] finished: %d tasks, compute=%.0fms" % (args.name, executed, compute_s * 1000))


if __name__ == "__main__":
    main()