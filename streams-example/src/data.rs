use crate::cpu::CpuReport;
use crate::memory::MemoryReport;

/// The different kinds of system measurements we collect.
#[derive(Debug)]
pub(crate) enum Measurement {
    Cpu(CpuReport),
    Memory(MemoryReport),
}

/// A stream event: either a new data sample or a reporting tick.
#[derive(Debug)]
pub(crate) enum Event {
    Data(Measurement),
    Tick,
}
