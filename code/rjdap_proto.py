"""RJDAP v1 - Reliable Job Dispatch & Aggregation Protocol (wire format + helpers).

Header (15 bytes, network byte order, struct format '!BBHIBHI'):

  offset size field
  0      1    Ver(4 bits) | MsgType(4 bits)
  1      1    Flags        (bit0 = FIN: no more work)
  2      2    Worker_ID
  4      4    Task_ID
  8      1    Attempt_Num
  9      2    Payload_Len
  11     4    Payload_Checksum (CRC32 of payload)

Total datagram (header + payload) is always <= 512 bytes.
"""
import csv
import os
import struct
import time
import zlib

VERSION = 1
MAX_DATAGRAM = 512

# Message types
WORKER_JOIN, JOIN_ACK, HEARTBEAT, TASK_DISPATCH, TASK_RESULT, ACK_RESULT, ERROR = range(7)
NAMES = ["WORKER_JOIN", "JOIN_ACK", "HEARTBEAT", "TASK_DISPATCH",
         "TASK_RESULT", "ACK_RESULT", "ERROR"]

FLAG_FIN = 0x01

# ACK_RESULT payload
ACK_ACCEPTED = 0
ACK_DUPLICATE = 1

HDR = struct.Struct("!BBHIBHI")
HDR_LEN = HDR.size  # 15

TASK_FMT = struct.Struct("!8sIIB")   # seed, range_start, range_end, difficulty_bits
RESULT_FMT = struct.Struct("!BI")    # found (0/1), nonce


def pack(msg_type, worker_id=0, task_id=0, attempt=0, payload=b"", flags=0):
    """Build a validated RJDAP datagram.

    Invalid field values raise ValueError instead of being silently truncated
    by struct.pack or masked into a different value.
    """
    if not isinstance(msg_type, int) or not 0 <= msg_type <= ERROR:
        raise ValueError("invalid message type")
    if not isinstance(worker_id, int) or not 0 <= worker_id <= 0xFFFF:
        raise ValueError("worker_id must be between 0 and 65535")
    if not isinstance(task_id, int) or not 0 <= task_id <= 0xFFFFFFFF:
        raise ValueError("task_id must be between 0 and 4294967295")
    if not isinstance(attempt, int) or not 0 <= attempt <= 0xFF:
        raise ValueError("attempt must be between 0 and 255")
    if not isinstance(flags, int) or flags & ~FLAG_FIN:
        raise ValueError("unsupported flag bits")
    if not isinstance(payload, (bytes, bytearray, memoryview)):
        raise TypeError("payload must be bytes-like")

    payload = bytes(payload)
    if len(payload) > 0xFFFF:
        raise ValueError("payload is too large for the header")
    if HDR_LEN + len(payload) > MAX_DATAGRAM:
        raise ValueError("datagram exceeds 512 bytes")

    header = HDR.pack(
        (VERSION << 4) | msg_type,
        flags,
        worker_id,
        task_id,
        attempt,
        len(payload),
        zlib.crc32(payload) & 0xFFFFFFFF,
    )
    return header + payload


def unpack(data):
    """Return a dict or None if the datagram is malformed / corrupted."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return None

    data = bytes(data)
    if len(data) < HDR_LEN or len(data) > MAX_DATAGRAM:
        return None

    vt, flags, wid, tid, att, plen, csum = HDR.unpack_from(data)

    msg_type = vt & 0x0F
    if (vt >> 4) != VERSION or msg_type > ERROR:
        return None
    if flags & ~FLAG_FIN:
        return None

    # The datagram must contain exactly the declared payload length.
    if len(data) != HDR_LEN + plen:
        return None

    payload = data[HDR_LEN:]
    if (zlib.crc32(payload) & 0xFFFFFFFF) != csum:
        return None

    return {
        "type": msg_type,
        "flags": flags,
        "worker_id": wid,
        "task_id": tid,
        "attempt": att,
        "payload": payload,
    }


def leading_zero_bits(digest):
    n = int.from_bytes(digest, "big")
    return len(digest) * 8 - n.bit_length()


def seed_for_task(task_id, base_seed=2026):
    """Deterministic 8-byte seed per task."""
    import hashlib
    return hashlib.sha256(b"rjdap-%d-%d" % (base_seed, task_id)).digest()[:8]


def compute_task(seed, start, end, difficulty):
    """Trivial compute loop: find first nonce in [start,end) with
    sha256(seed||nonce) having >= difficulty leading zero bits."""
    import hashlib
    for nonce in range(start, end):
        d = hashlib.sha256(seed + struct.pack("!I", nonce)).digest()
        if leading_zero_bits(d) >= difficulty:
            return True, nonce
    return False, 0


class PacketLog:
    """CSV packet log: timestamp, direction, type, peer, worker, task, attempt, bytes."""

    def __init__(self, path):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.f = open(path, "w", newline="")
        self.w = csv.writer(self.f)
        self.w.writerow(["timestamp", "dir", "msg_type", "peer", "worker_id",
                         "task_id", "attempt", "bytes"])

    def log(self, direction, msg_type, peer, wid, tid, attempt, nbytes):
        self.w.writerow(["%.6f" % time.time(), direction, NAMES[msg_type],
                         "%s:%s" % peer if peer else "", wid, tid, attempt, nbytes])
        self.f.flush()

    def close(self):
        self.f.flush()
        self.f.close()
