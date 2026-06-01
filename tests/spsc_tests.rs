//! Tests for the SPSC ring buffer.
//!
//! Single-thread tests verify basic invariants.
//! Multi-thread tests spawn one producer and one consumer thread,
//! exchange a large number of items, and verify in-order delivery
//! with no duplicates and no losses.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use tinyspsc::{channel, PushError};

// ---------------------------------------------------------------------------
//  Single-threaded basics
// ---------------------------------------------------------------------------

#[test]
fn push_pop_one() {
    let (mut tx, mut rx) = channel::<i32>(8);
    tx.send(42).unwrap();
    assert_eq!(rx.recv(), Some(42));
    assert_eq!(rx.recv(), None);
}

#[test]
fn empty_queue_returns_none() {
    let (_tx, mut rx) = channel::<i32>(8);
    assert_eq!(rx.recv(), None);
}

#[test]
fn full_queue_rejects_push() {
    let (mut tx, _rx) = channel::<u32>(4);
    for i in 0..4 {
        tx.send(i).unwrap();
    }
    match tx.send(99) {
        Err(PushError(99)) => {}
        other => panic!("expected PushError(99), got {other:?}"),
    }
}

#[test]
fn fifo_order_single_thread() {
    let (mut tx, mut rx) = channel::<u32>(8);
    for i in 0..8 {
        tx.send(i).unwrap();
    }
    for expected in 0..8 {
        assert_eq!(rx.recv(), Some(expected));
    }
    assert_eq!(rx.recv(), None);
}

#[test]
fn capacity_reflects_constructor() {
    let (tx, rx) = channel::<u32>(123);
    assert_eq!(tx.capacity(), 123);
    assert_eq!(rx.capacity(), 123);
}

#[test]
fn wraparound_after_capacity_drain() {
    // Push N, drain N, push N again -- exercises the ring's index modulo logic.
    let (mut tx, mut rx) = channel::<u32>(4);
    for i in 0..4 {
        tx.send(i).unwrap();
    }
    for expected in 0..4 {
        assert_eq!(rx.recv(), Some(expected));
    }
    for i in 100..104 {
        tx.send(i).unwrap();
    }
    for expected in 100..104 {
        assert_eq!(rx.recv(), Some(expected));
    }
    assert_eq!(rx.recv(), None);
}

// ---------------------------------------------------------------------------
//  Multi-threaded: the headline correctness test
// ---------------------------------------------------------------------------

#[test]
fn one_million_items_in_order_no_loss() {
    const N: u64 = 1_000_000;
    let (mut tx, mut rx) = channel::<u64>(1024);

    let producer = thread::spawn(move || {
        for i in 0..N {
            // Spin while queue is full
            while tx.send(i).is_err() {
                std::hint::spin_loop();
            }
        }
    });

    let consumer = thread::spawn(move || {
        let mut expected = 0u64;
        while expected < N {
            if let Some(v) = rx.recv() {
                assert_eq!(v, expected, "out-of-order delivery at item {expected}");
                expected += 1;
            } else {
                std::hint::spin_loop();
            }
        }
    });

    producer.join().expect("producer panicked");
    consumer.join().expect("consumer panicked");
}

#[test]
fn ten_million_throughput_smoke_test() {
    // Same shape as the headline test but more items.  Just verifies
    // the queue doesn't deadlock or lose items under sustained load.
    const N: u64 = 10_000_000;
    let (mut tx, mut rx) = channel::<u64>(4096);
    let producer = thread::spawn(move || {
        for i in 0..N {
            while tx.send(i).is_err() {
                std::hint::spin_loop();
            }
        }
    });
    let mut next = 0u64;
    while next < N {
        if let Some(v) = rx.recv() {
            assert_eq!(v, next);
            next += 1;
        }
    }
    producer.join().unwrap();
}

// ---------------------------------------------------------------------------
//  Drop semantics
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct DropCounter {
    drops: Arc<AtomicUsize>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn drop_runs_for_items_pulled_out() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (mut tx, mut rx) = channel::<DropCounter>(4);
    for _ in 0..3 {
        tx.send(DropCounter { drops: drops.clone() }).unwrap();
    }
    // Pop all three; each should drop when the binding goes out of scope.
    for _ in 0..3 {
        let _v = rx.recv().unwrap();
    }
    assert_eq!(drops.load(Ordering::SeqCst), 3);
}

#[test]
fn drop_runs_for_items_still_in_queue_when_channel_dies() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (mut tx, _rx) = channel::<DropCounter>(8);
        for _ in 0..5 {
            tx.send(DropCounter { drops: drops.clone() }).unwrap();
        }
        // Drop both ends without draining
    }
    // The Inner Drop impl should have dropped the 5 items still in the buffer
    assert_eq!(drops.load(Ordering::SeqCst), 5);
}

#[test]
fn drop_runs_correctly_after_wraparound() {
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (mut tx, mut rx) = channel::<DropCounter>(4);
        // push 4, pop 4, push 3 -> head=7, tail=4
        for _ in 0..4 {
            tx.send(DropCounter { drops: drops.clone() }).unwrap();
        }
        for _ in 0..4 {
            rx.recv();   // dropped on the way out of scope
        }
        for _ in 0..3 {
            tx.send(DropCounter { drops: drops.clone() }).unwrap();
        }
        // drops the 3 still in queue
    }
    assert_eq!(drops.load(Ordering::SeqCst), 7);
}
