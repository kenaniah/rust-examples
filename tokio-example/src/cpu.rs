use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::data::Measurement;

/// A single CPU telemetry sample.
#[derive(Debug)]
pub(crate) struct CpuReport {
    pub(crate) temperature_c: f32,
    pub(crate) load_avg: f32,
}

/// Runs the CPU telemetry producer.
///
/// This function is designed to be the body of a `tokio::task::spawn()` call.
/// It generates mock CPU readings at ~100 Hz and sends them through the
/// provided `mpsc::Sender`.
///
/// # Shutdown behavior
///
/// The task exits cleanly when either:
/// - The `CancellationToken` is cancelled (graceful shutdown signalled)
/// - The channel `tx` is closed (receiver dropped)
///
/// # Backpressure
///
/// Because `tx` is a **bounded** sender, `tx.send().await` will suspend this
/// task if the channel buffer is full. This prevents the fast producer from
/// overwhelming a slow consumer — Tokio's built-in backpressure.
pub(crate) async fn run_cpu_producer(tx: mpsc::Sender<Measurement>, token: CancellationToken) {
    let mut tick: u32 = 0;

    loop {
        // `tokio::select!` races multiple futures. The first branch to
        // complete wins; the others are cancelled. This is the idiomatic
        // way to combine "do work" with "watch for shutdown".
        tokio::select! {
            // Branch 1: shutdown was requested.
            // `biased` is not used here so both branches are polled fairly.
            () = token.cancelled() => {
                break;
            }

            // Branch 2: wait for the next sample interval.
            () = tokio::time::sleep(Duration::from_millis(10)) => {
                let t = tick as f32;
                let report = CpuReport {
                    temperature_c: 55.0 + (t * 0.15).sin() * 12.0 + (t * 0.4).cos() * 3.0,
                    load_avg: 2.0 + (t * 0.07).sin() * 1.5 + (t * 0.23).cos() * 0.5,
                };

                // Send the measurement into the channel.
                // If the receiver has been dropped, `send` returns Err and
                // we break out of the loop.
                if tx.send(Measurement::Cpu(report)).await.is_err() {
                    break;
                }

                tick += 1;
            }
        }
    }

    println!("[cpu] shutting down");
}

