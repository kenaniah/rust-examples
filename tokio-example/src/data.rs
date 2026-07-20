use crate::cpu::CpuReport;
use crate::memory::MemoryReport;

/// The different kinds of system measurements produced by our tasks.
///
/// This enum unifies heterogeneous producer outputs into a single type
/// that can travel through one shared `mpsc` channel. Each variant wraps
/// the report struct from its respective producer module.
#[derive(Debug)]
pub(crate) enum Measurement {
    Cpu(CpuReport),
    Memory(MemoryReport),
}
