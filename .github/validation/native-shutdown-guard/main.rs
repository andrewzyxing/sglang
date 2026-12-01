//! Two-thread CPU microbenchmark of the pipeline guard, outside an active drain.
//! Same source and channel in both arms. No model, network, Python FFI or tokenizer.
#![allow(dead_code)]

#[path = "../../../rust/sglang-server/src/api_server/core/drain.rs"]
mod drain;
#[path = "../../../rust/sglang-server/src/utils/inflight.rs"]
pub(crate) mod inflight;
mod utils {
    pub(crate) use crate::inflight;
}

use std::hint::black_box;
use std::sync::{Arc, Barrier, mpsc::sync_channel};
use std::time::{Duration, Instant};

use drain::DrainState;
use inflight::InFlight;

const SIZE: usize = 256;
const POLLS: usize = 4_096;

fn sample(enabled: bool, polls: usize) -> f64 {
    let state = Arc::new(DrainState::new(enabled, Duration::from_secs(30)));
    let barrier = Arc::new(Barrier::new(2));
    let (tx, rx) = sync_channel::<Vec<Option<InFlight>>>(8);
    let elapsed = std::thread::scope(|threads| {
        let waiter = barrier.clone();
        let scheduler = state.clone();
        let consumer = threads.spawn(move || {
            waiter.wait();
            let mut popped = 0;
            for mut entries in rx {
                popped += entries.len();
                let report = scheduler.finish_scheduler_poll(
                    entries.iter_mut().filter_map(Option::take),
                );
                black_box(report);
            }
            popped
        });
        barrier.wait();
        let start = Instant::now();
        for _ in 0..polls {
            let mut entries = Vec::with_capacity(SIZE);
            for _ in 0..SIZE {
                // The pipeline guard and the late-generation latch are the
                // additional steady-state work in submit_with_generation.
                let guard = if black_box(enabled) {
                    let guard = state.track();
                    assert!(!state.is_latched());
                    Some(guard)
                } else {
                    None
                };
                entries.push(guard);
            }
            tx.send(black_box(entries)).unwrap();
        }
        drop(tx);
        assert_eq!(consumer.join().unwrap(), SIZE * polls);
        start.elapsed()
    });
    elapsed.as_secs_f64() * 1e9 / (SIZE * polls) as f64
}

fn main() {
    println!("steady-state guard microbenchmark; batch={SIZE} polls={POLLS} iterations=7");
    for enabled in [false, true] {
        black_box(sample(enabled, 256));
    }
    let mut off = Vec::new();
    let mut on = Vec::new();
    for round in 0..7 {
        let mut row = [0.0; 2];
        for enabled in [round % 2 == 1, round % 2 == 0] {
            row[usize::from(enabled)] = sample(enabled, POLLS);
        }
        println!("round={} off_ns_per_item={:.2} on_ns_per_item={:.2}", round + 1, row[0], row[1]);
        off.push(row[0]);
        on.push(row[1]);
    }
    off.sort_by(f64::total_cmp);
    on.sort_by(f64::total_cmp);
    println!("median_off_ns_per_item={:.2} median_on_ns_per_item={:.2}", off[3], on[3]);
}
