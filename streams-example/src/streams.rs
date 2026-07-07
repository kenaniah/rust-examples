use std::time::Duration;

use crate::data::{CpuReport, MemoryReport};
use futures::Stream;
use futures::stream::unfold;

/// Produces mock CPU readings at ~100 Hz.
pub(crate) fn cpu_stream() -> impl Stream<Item = CpuReport> {
    unfold(0, |tick| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let t = tick as f32;
        // Deterministic "noise" from layered trig waves
        let temperature_c = 55.0 + (t * 0.15).sin() * 12.0 + (t * 0.4).cos() * 3.0;
        let load_avg = 2.0 + (t * 0.07).sin() * 1.5 + (t * 0.23).cos() * 0.5;
        Some((
            CpuReport {
                temperature_c,
                load_avg,
            },
            tick + 1,
        ))
    })
}

/// Produces mock Memory readings at ~40 Hz.
pub(crate) fn memory_stream() -> impl Stream<Item = MemoryReport> {
    unfold(0, |tick| async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let memory_pct = rand::random::<f32>() % 100.0 + 1.0;
        Some((MemoryReport { memory_pct }, tick + 1))
    })
}

/// A clock that fires once per `period`.
///
/// The first tick is *delayed* (not immediate), so the first
/// reporting window has data in it.
pub(crate) fn tick_stream(period: Duration) -> impl Stream<Item = ()> {
    unfold((), move |()| async move {
        tokio::time::sleep(period).await;
        Some(((), ()))
    })
}
