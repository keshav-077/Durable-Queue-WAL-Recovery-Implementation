"""Verifier for WALQueue — behavioural contract tests."""

import json
import os
import struct
import sys
import tempfile
import zlib

import pytest

sys.path.insert(0, "/app")
from wal_queue import WALQueue, WAL_PATH, HEADER_SIZE


# ── helpers ──────────────────────────────────────────────────

def _parse_wal(path: str) -> list:
    """Read raw WAL records without any CRC verification."""
    records = []
    with open(path, "rb") as f:
        while True:
            header = f.read(HEADER_SIZE)
            if len(header) < HEADER_SIZE:
                break
            lsn, checksum, payload_len = struct.unpack("<III", header)
            if payload_len > 10_000_000:
                break
            payload_bytes = f.read(payload_len)
            if len(payload_bytes) < payload_len:
                break
            records.append((lsn, checksum, payload_bytes))
    return records


def _seed_copy() -> str:
    """Copy the staging WAL to a temp file and return its path."""
    fd, path = tempfile.mkstemp(suffix=".wal")
    os.close(fd)
    with open(WAL_PATH, "rb") as src, open(path, "wb") as dst:
        dst.write(src.read())
    return path


def _tmp_wal() -> str:
    """Create an empty temp file and return its path."""
    fd, path = tempfile.mkstemp(suffix=".wal")
    os.close(fd)
    return path


# ── tests on the staging WAL ────────────────────────────────

def test_recover_staging_wal_returns_three_live_records():
    q = WALQueue(WAL_PATH)
    q.recover()
    assert len(q) == 3


def test_recover_staging_wal_yields_correct_job_ids():
    path = _seed_copy()
    try:
        q = WALQueue(path)
        q.recover()
        ids = set()
        while len(q) > 0:
            job = q.dequeue()
            if job is None:
                break
            ids.add(job.get("id"))
        assert ids == {"job-003", "job-004", "job-005"}
    finally:
        os.unlink(path)


def test_recover_staging_wal_preserves_fifo_order():
    path = _seed_copy()
    try:
        q = WALQueue(path)
        q.recover()
        results = []
        while len(q) > 0:
            results.append(q.dequeue())
        assert len(results) == 3
        assert results[0]["id"] == "job-003"
        assert results[1]["id"] == "job-004"
        assert results[2]["id"] == "job-005"
    finally:
        os.unlink(path)


# ── basic operations ────────────────────────────────────────

def test_dequeue_empty_queue_returns_none():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        assert q.dequeue() is None
    finally:
        os.unlink(path)


def test_enqueue_writes_valid_crc32_checksum():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        job = {"id": "test-job", "task": "ping"}
        q.enqueue(job)

        records = _parse_wal(path)
        assert len(records) == 1

        lsn, stored_checksum, payload_bytes = records[0]
        expected_checksum = zlib.crc32(payload_bytes) & 0xFFFFFFFF
        assert stored_checksum == expected_checksum
    finally:
        os.unlink(path)


def test_enqueue_assigns_sequential_lsns():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        q.enqueue({"id": "a"})
        q.enqueue({"id": "b"})
        q.enqueue({"id": "c"})

        records = _parse_wal(path)
        lsns = [r[0] for r in records]
        assert lsns == [1, 2, 3]
    finally:
        os.unlink(path)


# ── write-recover round-trip ────────────────────────────────

def test_write_recover_roundtrip_preserves_data():
    path = _tmp_wal()
    try:
        q1 = WALQueue(path)
        q1.enqueue({"id": "r1", "v": 10})
        q1.enqueue({"id": "r2", "v": 20})

        q2 = WALQueue(path)
        q2.recover()
        assert len(q2) == 2
        first = q2.dequeue()
        second = q2.dequeue()
        assert first["id"] == "r1" and first["v"] == 10
        assert second["id"] == "r2" and second["v"] == 20
    finally:
        os.unlink(path)


# ── checkpoint ──────────────────────────────────────────────

def test_checkpoint_truncates_wal_and_resets_lsn():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        q.enqueue({"id": "pre"})
        q.checkpoint()

        assert os.path.getsize(path) == 0

        q.enqueue({"id": "post"})
        records = _parse_wal(path)
        assert len(records) == 1
        assert records[0][0] == 1
    finally:
        os.unlink(path)


# ── binary layout ───────────────────────────────────────────

def test_binary_record_layout_matches_spec():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        job = {"id": "layout-check", "x": 99}
        q.enqueue(job)

        with open(path, "rb") as f:
            raw = f.read()

        assert len(raw) >= HEADER_SIZE

        lsn, checksum, payload_len = struct.unpack("<III", raw[:HEADER_SIZE])
        assert lsn == 1
        assert payload_len < len(raw)

        payload_bytes = raw[HEADER_SIZE : HEADER_SIZE + payload_len]
        assert len(payload_bytes) == payload_len

        decoded = json.loads(payload_bytes.decode("utf-8"))
        assert decoded == job

        expected_checksum = zlib.crc32(payload_bytes) & 0xFFFFFFFF
        assert checksum == expected_checksum
    finally:
        os.unlink(path)


# ── dequeue + recover ───────────────────────────────────────

def test_recover_after_dequeue_skips_tombstoned_records():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        q.enqueue({"id": "x1"})
        q.enqueue({"id": "x2"})
        q.enqueue({"id": "x3"})
        q.dequeue()

        q2 = WALQueue(path)
        q2.recover()
        assert len(q2) == 2
        first = q2.dequeue()
        second = q2.dequeue()
        assert first["id"] == "x2"
        assert second["id"] == "x3"
        assert q2.dequeue() is None
    finally:
        os.unlink(path)


def test_dequeue_appends_tombstone_record():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        q.enqueue({"id": "only"})
        q.dequeue()
        q.enqueue({"id": "after"})

        records = _parse_wal(path)
        assert len(records) == 3
        lsns = [r[0] for r in records]
        assert lsns == [1, 2, 3]
        payloads = [json.loads(p.decode("utf-8")) for _, _, p in records]
        assert payloads[0]["id"] == "only"
        assert payloads[1].get("__tombstone__") is True
        assert payloads[1]["id"] == "only"
        assert payloads[2]["id"] == "after"
    finally:
        os.unlink(path)


# ── checkpoint + LSN reset ──────────────────────────────────

def test_checkpoint_resets_lsn_for_subsequent_writes():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        for i in range(5):
            q.enqueue({"id": f"j{i}"})
        q.checkpoint()
        for i in range(3):
            q.enqueue({"id": f"n{i}"})

        records = _parse_wal(path)
        lsns = [r[0] for r in records]
        assert lsns == [1, 2, 3]
        payloads = [json.loads(p.decode("utf-8")) for _, _, p in records]
        assert [p["id"] for p in payloads] == ["n0", "n1", "n2"]
    finally:
        os.unlink(path)


def test_checkpoint_after_partial_dequeue_compacts_wal():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        q.enqueue({"id": "a"})
        q.enqueue({"id": "b"})
        q.dequeue()
        q.checkpoint()
        q.enqueue({"id": "c"})

        records = _parse_wal(path)
        assert len(records) == 1
        assert records[0][0] == 1
    finally:
        os.unlink(path)


# ── multi-dequeue LSN continuity ────────────────────────────

def test_multi_dequeue_maintains_lsn_continuity():
    path = _tmp_wal()
    try:
        q = WALQueue(path)
        q.enqueue({"id": "p1"})
        q.enqueue({"id": "p2"})
        q.dequeue()
        q.dequeue()
        q.enqueue({"id": "p3"})

        records = _parse_wal(path)
        assert [r[0] for r in records] == [1, 2, 3, 4, 5]
    finally:
        os.unlink(path)


# ── LSN gap rejection ──────────────────────────────────────

def test_recover_rejects_records_with_lsn_gap():
    path = _tmp_wal()
    try:
        # Build a WAL with an LSN gap (simulated partial corruption)
        with open(path, "wb") as f:
            for lsn, jid in [(1, "a"), (2, "b"), (5, "c")]:
                payload = json.dumps(
                    {"id": jid}, separators=(",", ":")
                ).encode()
                crc = zlib.crc32(payload) & 0xFFFFFFFF
                hdr = struct.pack("<III", lsn, crc, len(payload))
                f.write(hdr + payload)

        q = WALQueue(path)
        q.recover()
        assert len(q) == 2
    finally:
        os.unlink(path)
