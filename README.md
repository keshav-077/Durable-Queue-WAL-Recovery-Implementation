# Write-Ahead Log Queue Recovery

A durable FIFO queue implementation using Write-Ahead Logging (WAL) for crash-safe persistence. This project demonstrates debugging and fixing a broken WAL-based queue system that fails to correctly recover state after process restarts.

## 🎯 Overview

The `WALQueue` implementation broke after a recent refactor. The queue exhibits unreliable behavior after process restarts:
- Recovered state doesn't match what was originally enqueued
- Records persisted after a checkpoint don't integrate correctly with new queue instances
- FIFO ordering may be violated during recovery

This repository contains the broken implementation and comprehensive tests to verify correct behavior.

## 🏗️ Architecture

### Write-Ahead Log (WAL)

The queue uses a binary WAL format for durability. Each record follows this layout:

```
┌──────────┬──────────┬──────────────┬──────────────────┐
│ LSN (4B) │ CRC (4B) │ Length (4B)  │ Payload (varlen) │
└──────────┴──────────┴──────────────┴──────────────────┘
```

**Field Descriptions:**
- **LSN** (Log Sequence Number): Segment-local sequence number starting at 1, increments by 1 per record
- **CRC**: CRC-32 (IEEE) checksum of the raw payload bytes, masked to 32 bits
- **Length**: Byte length of the variable-length payload
- **Payload**: JSON-encoded job data or tombstone marker

### Tombstone Protocol

When a job is dequeued, a tombstone record is appended to the WAL:
```json
{"__tombstone__": true, "id": "<job-id>"}
```

During recovery, tombstone records are used to exclude previously consumed jobs from the reconstructed queue.

## 📁 Project Structure

```
Write-Ahead-Log-Queue-Recovery/
├── environment/
│   ├── wal_queue.py          # Main queue implementation (contains bugs)
│   ├── queue.wal             # Staging snapshot with correctly written records
│   └── Dockerfile            # Container environment setup
├── tests/
│   ├── test_outputs.py       # Comprehensive test suite
│   └── test.sh               # Test runner script
├── solution/
│   └── solve.sh              # Solution script
├── instruction.md            # Detailed task instructions
├── task.toml                 # Project metadata and configuration
└── README.md                 # This file
```

## 🚀 Getting Started

### Prerequisites

- Python 3.8+
- pytest

### Installation

1. Clone the repository:
```bash
git clone https://github.com/yourusername/Write-Ahead-Log-Queue-Recovery.git
cd Write-Ahead-Log-Queue-Recovery
```

2. Install dependencies:
```bash
pip install pytest
```

### Running Tests

Execute the test suite to verify the implementation:

```bash
cd environment
python -m pytest ../tests/test_outputs.py -v
```

## 🐛 Known Issues

The current implementation has multiple bugs affecting:
1. **Recovery Logic**: Queue state after recovery doesn't match pre-crash state
2. **Checkpoint Integration**: New records after checkpoint don't properly integrate
3. **LSN Management**: Sequence number handling may be incorrect
4. **Tombstone Processing**: Dequeued items may reappear after recovery

## ✅ Test Coverage

The test suite validates:
- ✓ Recovery from staging WAL (3 live records expected)
- ✓ Correct job IDs after recovery
- ✓ FIFO ordering preservation
- ✓ Empty queue behavior
- ✓ CRC-32 checksum validation
- ✓ Sequential LSN assignment
- ✓ Write-recover round-trip integrity
- ✓ Checkpoint truncation and LSN reset
- ✓ Binary record layout compliance
- ✓ Tombstone record handling
- ✓ Multi-dequeue LSN continuity
- ✓ LSN gap rejection

## 🔧 Task

**Objective**: Repair `/environment/wal_queue.py` so every test in `/tests/test_outputs.py` passes.

**Constraints**:
- Edit **only** `wal_queue.py`
- Preserve the existing 12-byte binary record layout
- Maintain FIFO ordering
- Do not modify test files

## 📊 Metadata

- **Difficulty**: Hard
- **Category**: Python, Data Engineering, Debugging
- **Tags**: Binary Formats, File Systems, WAL, Crash Recovery
- **Estimated Time**: 45-120 minutes

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📝 License

This project is open source and available under the MIT License.

## 👤 Author

**Kesavardhan Makireddi**
- Email: keshavardhan777@gmail.com

## 🔗 Resources

- [Write-Ahead Logging](https://en.wikipedia.org/wiki/Write-ahead_logging)
- [CRC-32 Checksum](https://en.wikipedia.org/wiki/Cyclic_redundancy_check)
- [FIFO Queue Data Structure](https://en.wikipedia.org/wiki/FIFO_(computing_and_electronics))

---

**Note**: The `/environment/queue.wal` file contains a staging snapshot captured before the bad deploy and serves as a reference for correctly written records.
