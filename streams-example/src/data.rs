use crate::cpu::CpuReport;
use crate::memory::MemoryReport;

/// An enum representing different types of system reports.
#[derive(Debug)]
pub(crate) enum SystemReport {
    Cpu(CpuReport),
    Memory(MemoryReport),
    ReportTick,
}
