//! # tokio-streams-example
//!
//! A practical introduction to building concurrent systems with Tokio.
//!
//! This binary demonstrates:
//!
//! - **`tokio::task::spawn`** — running work on the Tokio thread pool
//! - **`JoinHandle`** — tracking spawned tasks and awaiting their completion
//! - **`tokio::sync::mpsc`** — bounded multi-producer channels with backpressure
//! - **`tokio::signal::ctrl_c`** — listening for OS signals
//! - **`tokio_util::sync::CancellationToken`** — cooperative graceful shutdown
//! - **`tokio::select!`** — racing multiple async operations
//!
//! ## Architecture
//!
//! ```text
//! ┌────────────┐        ┌─────────────────┐
//! │ CPU task   │──┐     │                 │
//! └────────────┘  ├────►│   Aggregator    │───► stdout
//! ┌────────────┐  │     │   (windowed)    │
//! │ Memory task│──┘     │                 │
//! └────────────┘        └─────────────────┘
//!       mpsc channel           │
//!       (bounded=256)          │ ticker
//!                              ▼
//!                     flush every 2 seconds
//! ```
//!
//! The `main` function wires everything together:
//! 1. Creates a shared cancellation token and a bounded channel.
//! 2. Spawns producer tasks (CPU, memory) that send measurements.
//! 3. Spawns an aggregator task that receives and windows the data.
//! 4. Waits for Ctrl+C, then cancels all tasks and awaits their handles.

#![allow(clippy::vec_init_then_push)]

use std::time::Duration;

use tokio::signal;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::aggregator::run_aggregator;
use crate::cpu::run_cpu_producer;
use crate::memory::run_memory_producer;

mod aggregator;
mod cpu;
mod data;
mod memory;
mod stats;

#[tokio::main]
async fn main() {
    // --- 1. Shared shutdown signal -------------------------------------------
    //
    // A `CancellationToken` is the recommended way to broadcast "please stop"
    // to many tasks. Each task receives a clone (cheap — it's an Arc internally)
    // and can poll `token.cancelled()` inside `tokio::select!`.
    let token = CancellationToken::new();

    // --- 2. Bounded channel --------------------------------------------------
    //
    // `mpsc::channel(256)` creates a multi-producer, single-consumer channel
    // with a buffer of 256 messages. When the buffer is full, senders will
    // **await** (not error) — this is backpressure in action.
    //
    // Both producer tasks get a clone of `tx`; the aggregator owns `rx`.
    let (tx, rx) = mpsc::channel(256);

    // --- 3. Spawn producer tasks ---------------------------------------------
    //
    // `tokio::task::spawn` schedules work onto the Tokio runtime's thread pool.
    // It returns a `JoinHandle<T>` — a future that resolves when the task
    // finishes, giving you the return value (or a panic payload).
    //
    // We collect handles so we can `.await` them during shutdown to ensure
    // all tasks have exited cleanly before the process terminates.
    let mut handles: Vec<JoinHandle<()>> = Vec::new();

    handles.push(tokio::task::spawn(run_cpu_producer(
        tx.clone(),
        token.clone(),
    )));

    handles.push(tokio::task::spawn(run_memory_producer(
        tx.clone(),
        token.clone(),
    )));

    // --- 4. Spawn the aggregator task ----------------------------------------
    //
    // The aggregator consumes the receiving end of the channel. It flushes a
    // statistics report every 2 seconds.
    handles.push(tokio::task::spawn(run_aggregator(
        rx,
        Duration::from_secs(2),
        token.clone(),
    )));

    // Drop our copy of `tx` so the channel closes when all producers finish.
    // If we kept this alive, the aggregator's `rx.recv()` would never return
    // `None` — a common gotcha!
    drop(tx);

    // --- 5. Wait for Ctrl+C -------------------------------------------------
    //
    // `tokio::signal::ctrl_c()` is a future that resolves when the process
    // receives SIGINT (Unix) or Ctrl+C (Windows). This is the entry point
    // for graceful shutdown.
    println!("Pipeline running. Press Ctrl+C to stop.\n");

    signal::ctrl_c().await.expect("failed to listen for ctrl+c");

    println!("\nCtrl+C received — shutting down...\n");

    // --- 6. Cancel all tasks -------------------------------------------------
    //
    // Cancelling the token causes `token.cancelled()` to resolve in every
    // task's `select!` loop, prompting them to break and exit.
    token.cancel();

    // --- 7. Await all JoinHandles --------------------------------------------
    //
    // This ensures every task has finished its cleanup (printed its shutdown
    // message, flushed buffers, etc.) before we exit. Without this, the
    // process might terminate while tasks are still running.
    for handle in handles {
        // `JoinError` occurs only if a task panicked. We propagate it here
        // so panics aren't silently swallowed.
        handle.await.expect("task panicked");
    }

    println!("All tasks exited. Goodbye!");
}
