// ============================================================
// Snowflake ID Generator : snowflake.go
// ============================================================
//
// A 64-bit ID is assembled from three fields using bitwise ops:
//
//  Bit layout (64 bits total):
//  ┌────┬──────────────────────────────────────────┬────────────┬────────────┐
//  │ 0  │          timestamp (41 bits)             │ machineID  │  sequence  │
//  │    │  milliseconds since custom epoch         │ (10 bits)  │ (12 bits)  │
//  └────┴──────────────────────────────────────────┴────────────┴────────────┘
//  63   62                                         22           12           0
//
//  Bit 63    : always 0 (keeps IDs positive as signed int64)
//  Bits 62-22: 41-bit timestamp  -> ~69 years of IDs before overflow
//  Bits 21-12: 10-bit machine ID -> 1024 distinct nodes
//  Bits 11-0 : 12-bit sequence   -> 4096 IDs per millisecond per node
//
//  Assembly (Phase 1):
//    id =  (delta_ms << 22)   // push timestamp into bits 62-22
//       |  (machineID << 12)  // push machine ID into bits 21-12
//       |  sequence           // sequence sits in the low 12 bits
//
//  Concurrency contract (Phase 2):
//    * If two calls arrive in the same millisecond -> increment sequence
//    * If sequence overflows 4096 in one ms -> spin-wait for next ms
//    * A mutex serialises every call so no two goroutines read-modify-write
//      the shared (lastMs, sequence) state simultaneously
//
// Run:
//   go run snowflake.go
// ============================================================

package main

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// ─────────────────────────────────────────────────────────────────────────────
// Bit layout constants
// ─────────────────────────────────────────────────────────────────────────────

const (
	// Custom epoch: 2024-01-01 00:00:00 UTC in milliseconds.
	// All timestamps are stored as delta from this point.
	// Using a recent epoch maximises the useful lifespan of the 41-bit field.
	customEpochMs int64 = 1704067200000 // 2024-01-01T00:00:00Z

	// Bit widths
	timestampBits = 41
	machineIDBits = 10
	sequenceBits  = 12

	// Maximum values (derived from bit widths)
	maxMachineID = (1 << machineIDBits) - 1 //  1023
	maxSequence  = (1 << sequenceBits) - 1  //  4095

	// How many bits each field is shifted left before OR-ing
	machineIDShift  = sequenceBits                     // 12
	timestampShift  = sequenceBits + machineIDBits     // 22
)

// ─────────────────────────────────────────────────────────────────────────────
// Node : the generator.  One per physical server / process.
// ─────────────────────────────────────────────────────────────────────────────

type Node struct {
	mu        sync.Mutex // guards lastMs and sequence
	machineID int64
	lastMs    int64 // timestamp of the last generated ID
	sequence  int64 // counter within the current millisecond
}

// NewNode validates the machineID and returns a ready generator.
func NewNode(machineID int64) (*Node, error) {
	if machineID < 0 || machineID > maxMachineID {
		return nil, fmt.Errorf("machineID must be in range 0 to %d, got %d",
			maxMachineID, machineID)
	}
	return &Node{machineID: machineID}, nil
}

// nowMs returns the current Unix time in milliseconds.
func nowMs() int64 {
	return time.Now().UnixNano() / 1_000_000
}

// NextID generates the next unique 64-bit Snowflake ID.
//
// Critical section : protected by mu:
//   1. Get current ms.
//   2. Clock drift check.
//   3. Same ms as last call -> increment sequence.
//      Sequence overflow (>4095) -> spin until next ms.
//   4. New ms -> reset sequence to 0.
//   5. Assemble and return the ID.
func (n *Node) NextID() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	ms := nowMs()

	// ── Clock Drift Protection ───────────────────────────────────────────────────
	if ms < n.lastMs {
		panic(fmt.Sprintf("clock moved backwards by %d ms. Refusing to generate ID", n.lastMs-ms))
	}

	if ms == n.lastMs {
		// ── Same millisecond: increment the sequence ─────────────────────────
		n.sequence = (n.sequence + 1) & maxSequence

		if n.sequence == 0 {
			// Sequence wrapped around : we have exhausted 4096 IDs in this ms.
			// Busy-wait until the clock ticks to the next millisecond.
			// This is the correct Snowflake behaviour: block rather than
			// produce a duplicate.
			for ms <= n.lastMs {
				ms = nowMs()
			}
		}
	} else {
		// ── New millisecond: reset sequence ──────────────────────────────────
		n.sequence = 0
	}

	n.lastMs = ms

	// ── Bitwise assembly (Phase 1) ────────────────────────────────────────────
	//
	//  deltaMs: how many milliseconds since our custom epoch
	//           stored in 41 bits -> fits ~69 years
	//
	//  Step 1: shift deltaMs left by 22 positions
	//          puts the timestamp in bits 62-22
	//          bits 21-0 are zeros (will be filled by steps 2 and 3)
	//
	//  Step 2: shift machineID left by 12 positions
	//          puts machine ID in bits 21-12
	//          bits 11-0 are zeros (will be filled by step 3)
	//
	//  Step 3: OR in the sequence
	//          sequence sits in the low 12 bits as-is
	//
	//  OR combines them because the fields occupy non-overlapping bit ranges.
	//  Using OR on non-overlapping ranges is equivalent to addition but
	//  makes the intent explicit: "pack these fields side by side".

	deltaMs := ms - customEpochMs

	id := (deltaMs << timestampShift) | // bits 62-22
		(n.machineID << machineIDShift) | // bits 21-12
		n.sequence                        // bits  11-0

	return id
}

// ─────────────────────────────────────────────────────────────────────────────
// Decode : reverse the bit operations to inspect a generated ID
// ─────────────────────────────────────────────────────────────────────────────

type Decoded struct {
	ID          int64
	TimestampMs int64
	WallClock   time.Time
	MachineID   int64
	Sequence    int64
}

func Decode(id int64) Decoded {
	// Masks isolate specific bit ranges.
	// Right-shifting moves a field back to bit-0 position.
	seqMask  := int64(maxSequence)               // 0b111111111111 (12 bits)
	machMask := int64(maxMachineID)              // 0b1111111111   (10 bits)

	seq     := id & seqMask
	machID  := (id >> machineIDShift) & machMask
	deltaMs := id >> timestampShift
	absMs   := deltaMs + customEpochMs

	return Decoded{
		ID:          id,
		TimestampMs: absMs,
		WallClock:   time.UnixMilli(absMs).UTC(),
		MachineID:   machID,
		Sequence:    seq,
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 1 : demonstrate the bit assembly
// ─────────────────────────────────────────────────────────────────────────────

func runPhase1(node *Node) {
	fmt.Println("═══════════════════════════════════════════════════════════════")
	fmt.Println("  Phase 1 : Bitwise Assembly")
	fmt.Println("═══════════════════════════════════════════════════════════════")
	fmt.Printf("  Custom epoch : %d ms  (2024-01-01T00:00:00Z)\n", customEpochMs)
	fmt.Printf("  Machine ID   : %d\n\n", node.machineID)
	fmt.Printf("  Bit layout:\n")
	fmt.Printf("    %-12s bits 62-22  (41 bits, ~69yr range)\n", "timestamp")
	fmt.Printf("    %-12s bits 21-12  (10 bits, 0 to 1023 nodes)\n", "machine ID")
	fmt.Printf("    %-12s bits  11-0  (12 bits, 4096 IDs/ms)\n\n", "sequence")

	// Generate 5 IDs and decode each one to show the internals
	fmt.Printf("  %-22s  %-12s  %-12s  %-6s  %s\n",
		"ID (int64)", "abs_ms", "machine", "seq", "wall clock")
	fmt.Println("  " + strings.Repeat("─", 72))

	for range 5 {
		id := node.NextID()
		d  := Decode(id)
		fmt.Printf("  %-22d  %-12d  %-12d  %-6d  %s\n",
			d.ID, d.TimestampMs, d.MachineID, d.Sequence, d.WallClock.Format(time.RFC3339Nano))
		time.Sleep(1 * time.Millisecond) // force distinct timestamps
	}

	// Show the bit-level view of one ID
	fmt.Println()
	id := node.NextID()
	d  := Decode(id)
	deltaMs := d.TimestampMs - customEpochMs

	fmt.Println("  Bit-level breakdown of one ID:")
	fmt.Printf("    id           = %d\n", id)
	fmt.Printf("    binary       = %064b\n", id)
	fmt.Printf("    delta_ms     = %d  (ms since custom epoch)\n", deltaMs)
	fmt.Printf("    delta_ms<<22 = %064b\n", deltaMs<<timestampShift)
	fmt.Printf("    machID<<12   = %064b\n", d.MachineID<<machineIDShift)
	fmt.Printf("    sequence     = %064b\n", d.Sequence)
	fmt.Printf("    OR result    = %064b\n", id)
	fmt.Println()
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 2 : concurrency test with 5000 goroutines
// ─────────────────────────────────────────────────────────────────────────────

func runPhase2(node *Node) {
	const numWorkers = 5000

	fmt.Println("═══════════════════════════════════════════════════════════════")
	fmt.Println("  Phase 2 : Concurrency Test (5000 goroutines)")
	fmt.Println("═══════════════════════════════════════════════════════════════")
	fmt.Printf("  Spawning %d goroutines simultaneously...\n\n", numWorkers)

	ids    := make([]int64, numWorkers)
	var wg sync.WaitGroup

	// Use a channel as a starting gun : all goroutines block on receive,
	// then proceed simultaneously when the channel is closed.
	// This maximises the chance that many goroutines land in the same ms,
	// forcing the sequence counter to do its job.
	startGun := make(chan struct{})

	for i := range numWorkers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGun        // block until the gun fires
			ids[idx] = node.NextID()
		}(i)
	}

	start := time.Now()
	close(startGun) // fire : all 5000 goroutines unblock at once
	wg.Wait()
	elapsed := time.Since(start)

	// ── Verification: scan for duplicates ────────────────────────────────────
	seen := make(map[int64]int, numWorkers)
	for _, id := range ids {
		seen[id]++
	}

	duplicateCount := 0
	for id, count := range seen {
		if count > 1 {
			duplicateCount++
			fmt.Printf("  DUPLICATE id=%d  appeared %d times\n", id, count)
		}
	}

	// ── Stats ─────────────────────────────────────────────────────────────────
	// Find the spread of millisecond buckets
	msBuckets := make(map[int64]int, 20)
	maxSeq    := int64(0)
	for _, id := range ids {
		d := Decode(id)
		msBuckets[d.TimestampMs]++
		if d.Sequence > maxSeq {
			maxSeq = d.Sequence
		}
	}

	fmt.Printf("  IDs generated    : %d\n", numWorkers)
	fmt.Printf("  Unique IDs       : %d\n", len(seen))
	fmt.Printf("  Duplicates       : %d\n", duplicateCount)
	fmt.Printf("  Elapsed          : %v\n", elapsed)
	fmt.Printf("  Throughput       : %.0f IDs/sec\n",
		float64(numWorkers)/elapsed.Seconds())
	fmt.Printf("  Millisecond slots: %d  (IDs spread across this many ms)\n", len(msBuckets))
	fmt.Printf("  Max sequence seen: %d  (peak IDs in a single ms)\n\n", maxSeq)

	if duplicateCount == 0 {
		fmt.Println("  ✅  PASS : zero duplicates across 5000 concurrent goroutines.")
	} else {
		fmt.Printf("  ❌  FAIL : %d duplicate IDs detected. Check mutex on sequence.\n",
			duplicateCount)
	}

	// Print a sample of the first 10 decoded IDs
	fmt.Println("\n  Sample : first 10 IDs decoded:")
	fmt.Printf("  %-22s  %-10s  %-8s  %-6s\n", "ID", "abs_ms", "machine", "seq")
	fmt.Println("  " + strings.Repeat("─", 52))
	for i := range 10 {
		d := Decode(ids[i])
		fmt.Printf("  %-22d  %-10d  %-8d  %-6d\n",
			d.ID, d.TimestampMs, d.MachineID, d.Sequence)
	}
	fmt.Println()
}

// ─────────────────────────────────────────────────────────────────────────────
// main
// ─────────────────────────────────────────────────────────────────────────────

func main() {
	// Machine ID 1 : in a real system this would come from config,
	// a ZooKeeper node assignment, or the last octet of the server's IP.
	node, err := NewNode(1)
	if err != nil {
		panic(err)
	}

	runPhase1(node)
	runPhase2(node)
}