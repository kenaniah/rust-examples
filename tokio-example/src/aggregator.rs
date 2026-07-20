use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::data::Measurement;
use crate::stats::Accumulator;

/// Runs the aggregator task.
///
/// Receives `Measurement`s from the shared channel, accumulates them into
/// time-based windows, and prints a summary report every `window` duration.
///
/// # Design
///
/// This task demonstrates **`tokio::select!`** with three competing futures:
///
/// 1. **Receive a measurement** — feed it to the accumulator
/// 2. **Timer tick** — flush the window and print the report
/// 3. **Cancellation** — break out of the loop for graceful shutdown
///
/// The bounded `mpsc` channel provides **backpressure**: if the aggregator
/// can't keep up, producers will suspend on their `send().await` calls,
/// naturally slowing the pipeline without data loss.
///
/// # Arguments
///
/// * `rx` — receiving half of the bounded mpsc channel
/// * `window` — how often to flush accumulated data into a report
/// * `token` — cancellation token for graceful shutdown
pub(crate) async fn run_aggregator(
    mut rx: mpsc::Receiver<Measurement>,
    window: Duration,
    token: CancellationToken,
) {
    let start = Instant::now();
    let mut acc = Accumulator::new(start);

    // `tokio::time::interval` fires on a regular cadence.
    // The first tick completes immediately by default; we use
    // `tick()` once to consume it so the first window has data.
    let mut ticker = tokio::time::interval(window);
    ticker.tick().await; // discard the immediate first tick

    loop {
        tokio::select! {
            // Priority 1: check for shutdown.
            // `biased;` makes select check branches top-to-bottom rather
            // than randomly. This ensures shutdown is noticed promptly even
            // under heavy load.
            biased;

            () = token.cancelled() => {
                break;
            }

            // Priority 2: timer fires — flush the current window.
            _ = ticker.tick() => {
                let report = acc.flush();
                println!("{report}\n");
            }

            // Priority 3: receive a measurement from a producer.
            msg = rx.recv() => {
                match msg {
                    Some(measurement) => acc.record(measurement),
                    // All senders dropped — no more data coming.
                    None => break,
                }
            }
        }
    }

    println!("[aggregator] shutting down");
}
