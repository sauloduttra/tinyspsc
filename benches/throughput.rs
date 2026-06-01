//! Throughput benchmark: tinyspsc vs std::sync::mpsc::sync_channel.
//!
//! Single producer thread, single consumer thread, exchanging N
//! u64 items.  Measures wall-clock and reports ops/sec.  Run with:
//!
//!     cargo bench
//!
//! (We use `harness = false` in Cargo.toml so this file is a plain
//! binary -- no nightly libtest features required.)

use std::sync::mpsc::sync_channel;
use std::thread;
use std::time::Instant;

use tinyspsc::channel as spsc_channel;

const N: u64 = 10_000_000;

fn bench_tinyspsc() -> f64 {
    let (mut tx, mut rx) = spsc_channel::<u64>(4096);

    let t0 = Instant::now();

    let producer = thread::spawn(move || {
        for i in 0..N {
            while tx.send(i).is_err() {
                std::hint::spin_loop();
            }
        }
    });

    let mut sum: u64 = 0;
    let mut count: u64 = 0;
    while count < N {
        if let Some(v) = rx.recv() {
            sum = sum.wrapping_add(v);
            count += 1;
        } else {
            std::hint::spin_loop();
        }
    }
    producer.join().unwrap();

    let dt = t0.elapsed().as_secs_f64();
    std::hint::black_box(sum);
    dt
}

fn bench_std_mpsc() -> f64 {
    let (tx, rx) = sync_channel::<u64>(4096);

    let t0 = Instant::now();

    let producer = thread::spawn(move || {
        for i in 0..N {
            tx.send(i).expect("send failed");
        }
    });

    let mut sum: u64 = 0;
    for _ in 0..N {
        sum = sum.wrapping_add(rx.recv().expect("recv failed"));
    }
    producer.join().unwrap();

    let dt = t0.elapsed().as_secs_f64();
    std::hint::black_box(sum);
    dt
}

fn main() {
    println!("== tinyspsc throughput benchmark ==");
    println!("  items: {}", N);
    println!();

    // Warmup
    let _ = bench_tinyspsc();
    let _ = bench_std_mpsc();

    let s = bench_tinyspsc();
    let m = bench_std_mpsc();
    println!("  tinyspsc           : {s:.4}s   ->  {:.2} M ops/s", N as f64 / s / 1e6);
    println!("  std::sync::mpsc    : {m:.4}s   ->  {:.2} M ops/s", N as f64 / m / 1e6);
    println!();
    println!("  speedup (tinyspsc / std) : {:.2}x", m / s);
}
