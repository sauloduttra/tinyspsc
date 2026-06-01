//! tinyspsc -- a lock-free single-producer single-consumer ring buffer
//! in pure Rust.  Lamport 1983 algorithm.
//!
//! # Usage
//!
//! ```
//! use tinyspsc::channel;
//!
//! let (mut tx, mut rx) = channel::<u32>(1024);
//!
//! std::thread::spawn(move || {
//!     for i in 0..100 {
//!         while tx.send(i).is_err() {}     // spin while queue is full
//!     }
//! });
//!
//! let mut count = 0u32;
//! while count < 100 {
//!     if let Some(v) = rx.recv() {
//!         assert_eq!(v, count);
//!         count += 1;
//!     }
//! }
//! ```
//!
//! # Correctness sketch
//!
//! The queue is a fixed-capacity ring buffer with two monotonic 64-bit
//! counters `head` (= number of items ever pushed) and `tail` (= number
//! of items ever popped).  Both counters are stored as [`AtomicUsize`].
//!
//!   - The PRODUCER owns `head`: it is the only thread that mutates it.
//!     The producer reads `tail` to know whether the queue is full.
//!   - The CONSUMER owns `tail`: it is the only thread that mutates it.
//!     The consumer reads `head` to know whether the queue is empty.
//!
//! Because each counter has only one writer, no CAS is required.  The
//! memory ordering needed is:
//!
//!   - Producer reads `tail` with **Acquire**:  must observe any data
//!     the consumer wrote AFTER reading the slot, so we know that slot
//!     is now free.
//!   - Producer stores `head` with **Release**:  after the slot is
//!     written, publishing the new `head` makes the data visible to
//!     the consumer.
//!   - Consumer reads `head` with **Acquire**:  must observe data the
//!     producer wrote to the slot.
//!   - Consumer stores `tail` with **Release**:  signals that the slot
//!     has been read out so the producer may overwrite it later.
//!
//! With this pairing, every pop sees the data of the matching push,
//! and the queue never overruns or underruns (assuming single producer
//! and single consumer).  Type system enforces "single" by making
//! [`Producer`] and [`Consumer`] both [`Send`] but neither [`Clone`]
//! nor [`Sync`].

#![deny(unsafe_op_in_unsafe_fn)]

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

// ---------------------------------------------------------------------------
//  Internal shared state
// ---------------------------------------------------------------------------

struct Inner<T> {
    buf:      Box<[UnsafeCell<MaybeUninit<T>>]>,
    capacity: usize,
    head:     AtomicUsize,
    tail:     AtomicUsize,
}

// We promise that the Inner is only ever touched by one Producer and
// one Consumer at a time.  Each owns disjoint atomic state; the
// UnsafeCell slots are coordinated by the head/tail handshake.
unsafe impl<T: Send> Sync for Inner<T> {}

impl<T> Inner<T> {
    fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be > 0");
        let mut v = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            v.push(UnsafeCell::new(MaybeUninit::uninit()));
        }
        Self {
            buf:      v.into_boxed_slice(),
            capacity,
            head:     AtomicUsize::new(0),
            tail:     AtomicUsize::new(0),
        }
    }
}

impl<T> Drop for Inner<T> {
    fn drop(&mut self) {
        // Drop any items still in the queue.  At this point both
        // Producer and Consumer have been dropped, so no other thread
        // is touching the atomics -- we can use plain loads.
        let head = *self.head.get_mut();
        let tail = *self.tail.get_mut();
        for n in tail..head {
            let idx = n % self.capacity;
            // SAFETY: slots in [tail, head) are initialized values that
            // the consumer never popped.  We own them now and must drop them.
            unsafe {
                let cell = &mut *self.buf[idx].get();
                cell.assume_init_drop();
            }
        }
    }
}

// ---------------------------------------------------------------------------
//  Public API: channel(capacity) -> (Producer, Consumer)
// ---------------------------------------------------------------------------

/// Create a new bounded SPSC queue of the given capacity.  Returns the
/// (producer, consumer) handle pair.  Capacity must be positive.
pub fn channel<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let inner = Arc::new(Inner::new(capacity));
    (Producer { inner: inner.clone() }, Consumer { inner })
}

// ---------------------------------------------------------------------------
//  Producer half
// ---------------------------------------------------------------------------

pub struct Producer<T> {
    inner: Arc<Inner<T>>,
}

// Producer can be MOVED between threads but only ever owned by one at
// a time.  T: Send is enough; we are not Sync.
unsafe impl<T: Send> Send for Producer<T> {}

#[derive(Debug, PartialEq, Eq)]
pub struct PushError<T>(pub T);

impl<T> Producer<T> {
    /// Attempt to push `value`.  Returns `Err(PushError(value))` if the
    /// queue is full.
    pub fn send(&mut self, value: T) -> Result<(), PushError<T>> {
        // Relaxed: only this thread writes head.
        let head = self.inner.head.load(Ordering::Relaxed);
        // Acquire: synchronize-with the consumer's Release on tail.
        // Whatever the consumer did before publishing the new tail
        // (i.e., reading the slot it just freed) is visible to us.
        let tail = self.inner.tail.load(Ordering::Acquire);

        if head.wrapping_sub(tail) >= self.inner.capacity {
            return Err(PushError(value));
        }

        let idx = head % self.inner.capacity;
        // SAFETY: the slot at idx is currently UN-INITIALIZED (either it
        // never held data, or the consumer has already moved it out and
        // published the new tail, which we just observed).  No other
        // thread reads from this cell until we publish the new head.
        unsafe {
            let cell = &mut *self.inner.buf[idx].get();
            cell.write(value);
        }

        // Release: publish the new head.  Any thread that observes
        // head_new with Acquire will also see the write above.
        self.inner.head.store(head.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Capacity of the underlying ring buffer.
    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }
}

// ---------------------------------------------------------------------------
//  Consumer half
// ---------------------------------------------------------------------------

pub struct Consumer<T> {
    inner: Arc<Inner<T>>,
}

unsafe impl<T: Send> Send for Consumer<T> {}

impl<T> Consumer<T> {
    /// Attempt to pop the oldest value.  Returns `None` if the queue
    /// is empty.
    pub fn recv(&mut self) -> Option<T> {
        // Relaxed: only this thread writes tail.
        let tail = self.inner.tail.load(Ordering::Relaxed);
        // Acquire: synchronize-with producer's Release on head.  We
        // see the data the producer wrote in the matching slot.
        let head = self.inner.head.load(Ordering::Acquire);
        if head == tail {
            return None;
        }

        let idx = tail % self.inner.capacity;
        // SAFETY: the producer wrote to this slot BEFORE publishing the
        // new head, and we just observed that head, so the data is
        // valid.  We read it out and mark the slot free by advancing
        // tail (the publish below).
        let value = unsafe {
            let cell = &*self.inner.buf[idx].get();
            cell.assume_init_read()
        };
        // Release: publish the new tail.  After the producer observes
        // this with Acquire, it knows the slot is free and may write
        // again -- and importantly, it sees that any read from the cell
        // above has happened.
        self.inner.tail.store(tail.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    /// Approximate number of items currently in the queue.  Reads are
    /// Relaxed; the value may be slightly stale.
    pub fn len(&self) -> usize {
        let head = self.inner.head.load(Ordering::Relaxed);
        let tail = self.inner.tail.load(Ordering::Relaxed);
        head.wrapping_sub(tail)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.inner.capacity
    }
}
