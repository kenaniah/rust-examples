use std::time::Duration;

use futures::Stream;
use futures::stream::unfold;

/// A report containing memory usage information.
#[derive(Debug)]
pub(crate) struct MemoryReport {
    pub(crate) memory_pct: f32,
}

/// Produces mock Memory readings at ~40 Hz.
pub(crate) fn memory_stream() -> impl Stream<Item = MemoryReport> {
    unfold(0, |tick| async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let memory_pct = rand::random::<f32>() % 100.0 + 1.0;
        Some((MemoryReport { memory_pct }, tick + 1))
    })
}
