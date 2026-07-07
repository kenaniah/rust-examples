use std::time::Duration;

use futures::Stream;
use futures::stream::unfold;

/// A report containing CPU information.
#[derive(Debug)]
pub(crate) struct CpuReport {
    pub(crate) temperature_c: f32,
    pub(crate) load_avg: f32,
}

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
