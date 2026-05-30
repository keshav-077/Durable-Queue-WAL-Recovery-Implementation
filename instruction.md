# Durable Queue: WAL Recovery Implementation

`WALQueue` in `/app/wal_queue.py` broke after a recent refactor.  Operators
report that queue behaviour after process restarts is unreliable: recovered
state does not match what was enqueued, and records persisted after a
checkpoint do not integrate correctly with new queue instances.

## Task

Repair `/app/wal_queue.py` so every test in `/tests/test_outputs.py` passes.
Do **not** modify files under `/tests/`.

## Running the tests

```
cd /app
python -m pytest /tests/test_outputs.py -v
```

## Constraints

- Edit **only** `/app/wal_queue.py`.
- Preserve the existing on-disk binary record layout (12-byte header of
  three little-endian `uint32` fields, followed by the payload).
- The queue must maintain FIFO ordering.
- `/app/data/queue.wal` is a staging snapshot captured before the bad deploy
  and contains correctly written records.

## Notes

- The module docstring in `wal_queue.py` describes the intended record format
  and tombstone protocol.
- There may be more than one bug.
- Concurrency and file locking are not factors in this environment.
