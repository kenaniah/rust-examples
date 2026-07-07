use std::time::Duration;

use futures::{StreamExt as _, stream};
use tokio::time::Instant;

use crate::cpu::cpu_stream;
use crate::data::{Event, Measurement};
use crate::memory::memory_stream;
use crate::stats::Accumulator;
use crate::streams::tick_stream;

mod cpu;
mod data;
mod memory;
mod stats;
mod streams;

#[tokio::main]
async fn main() {
    // cpu_stream()
    //     .take(5)
    //     .for_each(|report| {
    //         println!("CPU Report: {:?}", report);
    //         futures::future::ready(())
    //     })
    //     .await;
    // println!("Finished processing CPU reports.\n");

    // memory_stream()
    //     .filter(|report| futures::future::ready(report.memory_pct > 60.0))
    //     .take(5)
    //     .for_each(|report| {
    //         println!("Memory Report: {:?}", report);
    //         futures::future::ready(())
    //     })
    //     .await;
    // println!("Finished processing Memory reports.\n");

    let start = Instant::now();

    // The entire pipeline reads as a single expression:
    //
    //   1. select(cpu, mem)   — merge two data streams fairly
    //   2. select(data, tick) — inject 2-second clock signals
    //   3. .scan()            — accumulate samples, flush on tick
    //   4. .filter_map()      — strip the None (data) items, keep Reports
    //   5. .take(3)           — stop after 3 reports (~6 s)
    //   6. .for_each().await  — drive the whole thing to completion
    stream::select(
        // Unify the CPU and memory streams into a single stream of `Event`s.
        stream::select(
            cpu_stream().map(|r| Event::Data(Measurement::Cpu(r))),
            memory_stream().map(|r| Event::Data(Measurement::Memory(r))),
        ),
        // Create a stream of ticks (every 2 seconds) and map them to `Event::Tick`.
        tick_stream(Duration::from_secs(2)).map(|()| Event::Tick),
    )
    // Windowed aggregation
    //
    //   `.scan(state, closure)` is fold-over-time:
    //   the closure receives `&mut Accumulator` plus
    //   each Event, and returns `Future<Option<B>>`.
    //
    //   • Some(value) → yield `value`, keep going
    //   • None        → terminate the stream
    //
    //   We always return `Some(...)` to keep the stream
    //   alive. The inner Option<Report> distinguishes
    //   "nothing to emit yet" from "here's a report".
    .scan(Accumulator::new(start), |acc, event| {
        std::future::ready(Some(acc.handle(event)))
    })
    .filter_map(std::future::ready) // Option<Report> → Report
    .take(3) // Stop after 3 reports (~6 s)
    .for_each(|report| async move {
        println!("{report}\n");
    })
    .await;

    println!("Pipeline finished in {:.2}s", start.elapsed().as_secs_f64());
}
