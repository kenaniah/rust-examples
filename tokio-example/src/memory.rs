use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::data::Measurement;

/// A single memory telemetry sample.
#[derive(Debug)]
pub(crate) struct MemoryReport {
    pub(crate) memory_pct: f32,
}

/// Runs the memory telemetry producer.
///
/// Generates mock memory-usage readings at ~40 Hz and sends them through
/// the shared `mpsc::Sender`.
///
/// # Shutdown behavior
///
/// Identical to the CPU producer — exits on cancellation or channel close.
///
/// # Backpressure
///
/// The bounded channel naturally throttles this producer if the aggregator
/// falls behind. No explicit rate-limiting logic is needed.
pub(crate) async fn run_memory_producer(tx: mpsc::Sender<Measurement>, token: CancellationToken) {
    loop {
        tokio::select! {
            () = token.cancelled() => {
                break;
            }

            () = tokio::time::sleep(Duration::from_millis(25)) => {
                let report = MemoryReport {
                    memory_pct: rand::random::<f32>() * 100.0,
                };

                if tx.send(Measurement::Memory(report)).await.is_err() {
                    break;
                }
            }
        }
    }

    println!("[memory] shutting down");
}
