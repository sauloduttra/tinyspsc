# tinyspsc

A **lock-free single-producer single-consumer ring buffer** in pure
Rust.  Implements Lamport's 1983 algorithm (the canonical SPSC) with
correct memory ordering, no `unsafe` in the public API, and a
channel-style `(Producer, Consumer)` split that makes "single-producer
single-consumer" a **compile-time** property.

```
$ cargo test --release
test result: ok. 11 passed; 0 failed
test result: ok. 1 passed; 0 failed   # doc test

$ cargo bench
== tinyspsc throughput benchmark ==
  items: 10000000

  tinyspsc           : 0.0973s   ->  102.78 M ops/s
  std::sync::mpsc    : 0.1054s   ->   94.85 M ops/s
  speedup (tinyspsc / std) : 1.08x
```

## Why SPSC?

Every low-latency engine -- HFT matching engines, audio mixers, kernel
IO completion paths -- has hot loops that move data between two threads:
one producing (network thread, market-data feed) and one consuming
(matching, order processing, audio rendering).  A *lock-free SPSC ring*
is the textbook primitive for this:

  - **Lock-free**: no mutex, no kernel hop, no priority inversion.
  - **Single-producer single-consumer**: no CAS needed (each counter
    has only one writer), so the synchronization is just a pair of
    memory-ordered loads and stores.
  - **Bounded**: fixed capacity means no allocation on the hot path.

This repo is the cleanest **~150-line** reference implementation
showing every operation, every `Ordering::*`, and why each is correct.

## How it works

The queue is a ring buffer with two monotonic 64-bit counters `head`
(total number of items ever pushed) and `tail` (total ever popped).
Slots in the buffer are addressed by `index % capacity`.

```
   producer thread                          consumer thread
   ─────────────────                        ─────────────────
   head: AtomicUsize  (only producer mutates)
   tail: AtomicUsize  (only consumer  mutates)
   buf:  [MaybeUninit<T>; CAP]
```

### Push (producer)

```rust
let head = inner.head.load(Relaxed);             // we own head -- Relaxed
let tail = inner.tail.load(Acquire);             // synchronize with consumer's Release
if head - tail >= CAP { return Err; }            // queue full
let idx = head % CAP;
unsafe { buf[idx].write(value); }                // slot owned by us
inner.head.store(head + 1, Release);             // publish data
```

### Pop (consumer)

```rust
let tail = inner.tail.load(Relaxed);             // we own tail -- Relaxed
let head = inner.head.load(Acquire);             // synchronize with producer's Release
if head == tail { return None; }                 // queue empty
let idx = tail % CAP;
let value = unsafe { buf[idx].assume_init_read() };
inner.tail.store(tail + 1, Release);             // free the slot
Some(value)
```

### Why these orderings

The producer's `store(head, Release)` and the consumer's
`load(head, Acquire)` form an **acquire-release** synchronization pair.
By the Rust / C++20 memory model, all writes the producer performed
*before* its Release (in particular, writing the data into `buf[idx]`)
are guaranteed to be visible to the consumer *after* its Acquire.

The mirror pair -- consumer's `store(tail, Release)` / producer's
`load(tail, Acquire)` -- prevents the producer from overwriting a slot
the consumer hasn't yet read.

The `Relaxed` loads on the counter we **own** are safe because no
other thread mutates that counter, so there is no race -- we are
reading our own most-recent write.

### Why we don't need CAS

CAS is needed when multiple writers want to update the same atomic.
SPSC has exactly one writer per counter (the producer for `head`, the
consumer for `tail`), so plain `load` / `store` with the right
orderings is sufficient.  Lamport 1983 proved this works; the
performance benefit over CAS-based MPMC queues is significant on
modern CPUs (avoids the cache-line ping-pong).

## API

```rust
use tinyspsc::channel;

let (mut tx, mut rx) = channel::<u32>(1024);

std::thread::spawn(move || {
    for i in 0..1_000_000 {
        while tx.send(i).is_err() {
            std::hint::spin_loop();              // queue full -- back off
        }
    }
});

let mut next = 0u32;
while next < 1_000_000 {
    if let Some(v) = rx.recv() {
        assert_eq!(v, next);
        next += 1;
    }
}
```

`Producer<T>` and `Consumer<T>` are `Send` but **not** `Clone` and not
`Sync` -- the type system encodes "exactly one of each".  You can move
the producer to a different thread (e.g. via `thread::spawn(move || ...)`),
but you can't have two producers at once.

## Tests — 12/12 passing in ~100 ms

```
Single-thread:
  push_pop_one
  empty_queue_returns_none
  full_queue_rejects_push
  fifo_order_single_thread
  capacity_reflects_constructor
  wraparound_after_capacity_drain    -- ring-modulo logic survives wrapping

Multi-thread (the real correctness claims):
  one_million_items_in_order_no_loss     -- 1M u64 through cap=1024 queue;
                                            consumer asserts strictly
                                            increasing sequence
  ten_million_throughput_smoke_test       -- 10M items, no deadlock, no loss

Drop semantics (memory safety under crash conditions):
  drop_runs_for_items_pulled_out          -- normal lifecycle
  drop_runs_for_items_still_in_queue_when_channel_dies
                                          -- both ends dropped without
                                            draining; items dropped exactly once
  drop_runs_correctly_after_wraparound    -- partial state through
                                            push 4, pop 4, push 3 -- drop
                                            counts exactly 7

Documentation:
  doctest in lib.rs
```

The **`one_million_items_in_order_no_loss`** test is the headline.  Two
threads, one shared queue of 1024 slots, 1M items pushed and 1M popped.
Consumer asserts `recv() == expected` on every successful pop.  Any
memory-ordering bug would show up as out-of-order delivery, duplicates,
or losses.

## Benchmark

```
items: 10,000,000

tinyspsc           : 0.0973 s    102.78 M ops/s
std::sync::mpsc    : 0.1054 s     94.85 M ops/s
```

**Honest framing**: the std `mpsc` on Rust 1.x is internally
optimized -- newer versions are built on top of crossbeam-channel,
which has a similar lock-free path for single-sender single-receiver.
So we don't beat it by much.

What this benchmark shows is that **our 150-line transparent
implementation matches std's heavily-engineered version**.  The value
of this repo is pedagogical: every `Ordering` is justified in code
comments and in this README, the safety story is explicit, and the
total surface area is small enough to read in one sitting.

## What's intentionally NOT here yet

  - **v0.2.0 -- MPSC variant** (many producers, one consumer) via
    Treiber stack or Michael-Scott queue.  Requires CAS.
  - **v0.2.0 alt -- batch push/pop** for amortized cost reduction.
  - **v0.3.0 -- cache-line padding** between `head` and `tail` to
    eliminate false sharing.  Probably a 1.5-2x win under contention.
  - **v0.3.0 alt -- park-on-empty / park-on-full** with `std::thread::park`
    so consumers don't spin when starved.

## References

- **Lamport, L. (1983).** *Specifying Concurrent Program Modules.*
  ACM TOPLAS 5(2): 190-222.  The original SPSC ring algorithm.
- **Boehm, H.-J. & Adve, S. (2008).** *Foundations of the C++
  Concurrency Memory Model.*  PLDI.  The acquire/release semantics
  that Rust inherits (with extra ergonomics).
- **The Rustonomicon, chapter on atomics.**
  <https://doc.rust-lang.org/nomicon/atomics.html>
- **Lê, N. M. et al. (2013).** *Correct and Efficient Bounded FIFO
  Queues.*  SBAC-PAD.  Formal verification of the same algorithm.

## Related repos

Two Rust repos in the portfolio now:

- [`tinysat`](https://github.com/sauloduttra/tinysat) -- DPLL SAT solver.
  Different domain (theorem proving) but same Rust idioms (pure stdlib,
  no unsafe in public API, channel-style ownership).
- [`lob-engine`](https://github.com/sauloduttra/lob-engine) -- C++
  matching engine.  The intended consumer of an SPSC: market-data
  thread pushes ticks into a queue read by the matching thread.  This
  repo is the isolated primitive that, in production, would be wired
  between the engine's network and matching threads.
