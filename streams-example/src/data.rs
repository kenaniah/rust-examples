#![allow(dead_code)]

/// A report containing CPU information.
#[derive(Debug)]
pub(crate) struct CpuReport {
    pub(crate) temperature_c: f32,
    pub(crate) load_avg: f32,
}

/// A report containing memory usage information.
#[derive(Debug)]
pub(crate) struct MemoryReport {
    pub(crate) memory_pct: f32,
}

/// An enum representing different types of system reports.
#[derive(Debug)]
pub(crate) enum SystemReport {
    Cpu(CpuReport),
    Memory(MemoryReport),
    ReportTick,
}
