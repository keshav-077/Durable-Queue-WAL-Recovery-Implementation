"""
Durable task queue backed by a write-ahead log.

Record layout on disk (all integers are unsigned 32-bit, little-endian):

    ┌──────────┬──────────┬──────────────┬──────────────────┐
    │ LSN (4B) │ CRC (4B) │ Length (4B)  │ Payload (varlen) │
    └──────────┴──────────┴──────────────┴──────────────────┘

  - LSN:    Segment-local sequence number, starting at 1.  Each record
            advances the counter by exactly one.
  - CRC:   CRC-32 (IEEE) of the raw payload bytes, masked to 32 bits.
  - Length: Byte length of the payload that follows.

Checkpoint truncates the physical WAL file and starts a fresh segment.

Dequeue appends a **tombstone** record so that recovery can exclude
previously consumed jobs.  Tombstone payload JSON shape:
    {"__tombstone__": true, "id": "<job-id>"}
"""

import json
import os
import struct
import zlib
from collections import deque
from typing import BinaryIO

WAL_PATH = "/app/data/queue.wal"
HEADER_SIZE = 12  # 3 × uint32

_MAX_PAYLOAD = 10 << 20  # 10 MiB sanity cap


class WALQueue:
    """FIFO job queue with crash-safe write-ahead log persistence."""

    def __init__(self, wal_path: str = WAL_PATH):
        self.wal_path = wal_path
        self.queue: deque[dict] = deque()
        self._lsn: int = 0
        self._seg_bytes: int = 0
        os.makedirs(os.path.dirname(self.wal_path), exist_ok=True)

    # ── checksum ─────────────────────────────────────────────

    def _compute_checksum(self, data: bytes) -> int:
        """CRC-32 (IEEE) masked to unsigned 32 bits."""
        return zlib.crc32(data, 1) & 0xFFFFFFFF

    # ── record I/O ───────────────────────────────────────────

    def _pack_header(self, lsn: int, crc: int, length: int) -> bytes:
        return struct.pack("<III", lsn, crc, length)

    def _unpack_header(self, raw: bytes) -> tuple[int, int, int]:
        return struct.unpack("<III", raw)

    def _write_record(self, payload_bytes: bytes) -> None:
        """Append a single WAL record (header + payload)."""
        self._lsn += 1
        crc = self._compute_checksum(payload_bytes)
        hdr = self._pack_header(self._lsn, crc, len(payload_bytes))
        with open(self.wal_path, "ab") as fh:
            n = fh.write(hdr + payload_bytes)
            self._seg_bytes += n

    def _read_record(self, fh: BinaryIO) -> tuple[int, int, bytes] | None:
        """Read one record from current file position.

        Returns ``(lsn, stored_crc, payload)`` or *None* on
        EOF / torn write.
        """
        raw = fh.read(HEADER_SIZE)
        if len(raw) < HEADER_SIZE:
            return None
        lsn, crc, plen = self._unpack_header(raw)
        if plen > _MAX_PAYLOAD:
            return None
        payload = fh.read(plen)
        if len(payload) < plen:
            return None
        return lsn, crc, payload

    def _apply_record(self, payload_bytes: bytes) -> None:
        """Interpret a WAL record and update in-memory state."""
        obj = json.loads(payload_bytes.decode("utf-8"))
        if obj.get("__tombstone__"):
            target = obj["id"]
            self.queue = deque(
                j for j in self.queue if j.get("job_id") != target
            )
        else:
            self.queue.append(obj)

    # ── recovery ─────────────────────────────────────────────

    def recover(self) -> None:
        """Replay WAL records to rebuild in-memory queue state."""
        if not os.path.exists(self.wal_path):
            return

        self.queue.clear()
        self._seg_bytes = 0
        seen: list[int] = []

        with open(self.wal_path, "rb") as fh:
            while True:
                rec = self._read_record(fh)
                if rec is None:
                    break

                lsn, stored_crc, payload = rec

                # Strict sequential LSN check — recovery halts on gap-broken LSNs
                if seen and lsn <= seen[-1]:
                    break

                # Integrity check
                if self._compute_checksum(payload) != stored_crc:
                    break

                self._apply_record(payload)
                seen.append(lsn)
                self._seg_bytes = fh.tell()

        self._lsn = seen[-1] if seen else 0

    # ── public API ───────────────────────────────────────────

    def enqueue(self, job: dict) -> None:
        """Persist a new job to the WAL and add it to the in-memory queue."""
        payload = json.dumps(job, separators=(",", ":")).encode("utf-8")
        self._write_record(payload)
        self.queue.append(job)

    def dequeue(self) -> dict | None:
        """Remove and return the oldest job, or *None* when empty."""
        if not self.queue:
            return None
        job = self.queue.popleft()
        self._lsn += 1
        tomb = json.dumps(
            {"__tombstone__": True, "id": job["id"]},
            separators=(",", ":"),
        ).encode("utf-8")
        self._write_record(tomb)
        return job

    def checkpoint(self) -> None:
        """Truncate the WAL and reset the segment counter."""
        with open(self.wal_path, "wb") as fh:
            fh.truncate(0)
        self._lsn = 1
        self._seg_bytes = 0

    def __len__(self) -> int:
        return len(self.queue)
