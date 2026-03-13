# Snowflake ID Generator in Go

A zero-dependency implementation of the Twitter Snowflake algorithm generating 64-bit distributed, time-sortable IDs.

## Bit Layout
* **Timestamp (41 bits):** Milliseconds since custom epoch (2024-01-01). 69-year lifespan.
* **Machine ID (10 bits):** Supports 1024 distinct generator nodes.
* **Sequence (12 bits):** Supports 4096 IDs per millisecond, per node.

## Concurrency and Safety
* **Mutex Serialization:** Prevents read-modify-write race conditions on the sequence counter.
* **Sequence Overflow:** Spin-waits until the next millisecond if 4096 IDs are generated within a single millisecond.
* **Clock Drift Protection:** Panics if the system clock synchronizes backwards, preventing the generation of duplicate IDs.

## Usage
Run the bitwise assembly demonstration and 5000-goroutine concurrency test:
```bash
go run snowflake.go
