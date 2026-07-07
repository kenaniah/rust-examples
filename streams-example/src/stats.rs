use std::{
    fmt::{Display, Formatter},
    time::Duration,
};

use tokio::time::Instant;

use crate::cpu::CpuReport;
use crate::data::{Event, Measurement};
use crate::memory::MemoryReport;

/// A struct to hold summary statistics for a set of samples.
pub(crate) struct Statistics {
    count: usize,
    avg: f32,
    min: f32,
    max: f32,
    p90: f32,
}

impl Statistics {
    /// Compute summary statistics from a slice of samples.
    /// Returns `None` when the slice is empty.
    fn compute(samples: &[f32]) -> Option<Self> {
        if samples.is_empty() {
            return None;
        }
        let mut sorted = samples.to_vec();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = sorted.len();
        let avg = sorted.iter().sum::<f32>() / n as f32;
        // Nearest-rank method for the 90th percentile
        let p90_idx = ((n as f32 * 0.90).ceil() as usize)
            .saturating_sub(1)
            .min(n - 1);
        Some(Self {
            count: n,
            avg,
            min: sorted[0],
            max: sorted[n - 1],
            p90: sorted[p90_idx],
        })
    }
}

impl Display for Statistics {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "n={:<3}  avg={:>6.2}  min={:>6.2}  max={:>6.2}  p90={:>6.2}",
            self.count, self.avg, self.min, self.max, self.p90
        )
    }
}

/// Mutable state carried by `.scan()` across the stream.
/// Collects samples during each window and flushes them on tick.
pub(crate) struct Accumulator {
    start: Instant,
    temps: Vec<f32>,
    loads: Vec<f32>,
    memory_use: Vec<f32>,
    report_seq: u32,
}

impl Accumulator {
    pub(crate) fn new(start: Instant) -> Self {
        Self {
            start,
            temps: Vec::new(),
            loads: Vec::new(),
            memory_use: Vec::new(),
            report_seq: 0,
        }
    }

    /// Ingest one sample.
    fn record(&mut self, m: Measurement) {
        match m {
            Measurement::Cpu(CpuReport {
                temperature_c,
                load_avg,
            }) => {
                self.temps.push(temperature_c);
                self.loads.push(load_avg);
            }
            Measurement::Memory(MemoryReport {
                memory_pct: used_memory_mb,
            }) => {
                self.memory_use.push(used_memory_mb);
            }
        }
    }

    /// Process one event: record data samples, flush on tick.
    pub(crate) fn handle(&mut self, event: Event) -> Option<StatisticsReport> {
        match event {
            Event::Data(measurement) => {
                self.record(measurement);
                None
            }
            Event::Tick => Some(self.flush()),
        }
    }

    /// Drain the current window and return a summary.
    fn flush(&mut self) -> StatisticsReport {
        self.report_seq += 1;
        let r = StatisticsReport {
            seq: self.report_seq,
            elapsed: self.start.elapsed(),
            cpu_temp: Statistics::compute(&self.temps),
            cpu_load: Statistics::compute(&self.loads),
            mem_used: Statistics::compute(&self.memory_use),
        };
        self.temps.clear();
        self.loads.clear();
        self.memory_use.clear();
        r
    }
}

pub(crate) struct StatisticsReport {
    seq: u32,
    elapsed: Duration,
    cpu_temp: Option<Statistics>,
    cpu_load: Option<Statistics>,
    mem_used: Option<Statistics>,
}

impl Display for StatisticsReport {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let w = 77;
        let bar = "=".repeat(w - 1);
        writeln!(f, "+{bar}+")?;
        writeln!(
            f,
            "|  Report #{:<3}      | t = {:.2}s{:>pad$}|",
            self.seq,
            self.elapsed.as_secs_f32(),
            "",
            pad = w - 31
        )?;
        writeln!(f, "+{bar}+")?;
        fn row(
            f: &mut Formatter<'_>,
            label: &str,
            s: &Option<Statistics>,
            w: usize,
        ) -> std::fmt::Result {
            let content = match s {
                Some(s) => format!("{s}"),
                None => "(no data)".to_string(),
            };
            let col = w - 22;
            writeln!(f, "|  {label:<16} | {content:<col$}|")
        }
        row(f, "CPU Temp (C)", &self.cpu_temp, w)?;
        row(f, "CPU Load", &self.cpu_load, w)?;
        row(f, "Mem Used (%)", &self.mem_used, w)?;
        write!(f, "+{bar}+")
    }
}
