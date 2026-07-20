# tokio-example

A concurrent telemetry pipeline built with [Tokio](https://tokio.rs). Spawns producer tasks for CPU and memory data, funnels measurements through a bounded channel, and aggregates them into windowed reports — with graceful Ctrl+C shutdown.

## Running

```sh
cargo run
```

Prints windowed statistics reports every 2 seconds. Press **Ctrl+C** to trigger graceful shutdown — each task logs a shutdown message before the process exits.

## Project Structure

```
src/
├── main.rs        — Wiring: spawn tasks, set up channels, handle shutdown
├── cpu.rs         — CPU producer task (~100 Hz)
├── memory.rs      — Memory producer task (~40 Hz)
├── aggregator.rs  — Consumer task: windowed aggregation + reporting
├── data.rs        — Shared types (Measurement enum)
└── stats.rs       — Accumulator + statistics computation
```

## Architecture

```mermaid
graph
    CPU["task: cpu producer\n~100 Hz"] -->|"Measurement::Cpu"| CH["mpsc channel\n(bounded, cap=256)"]
    MEM["task: memory producer\n~40 Hz"] -->|"Measurement::Memory"| CH
    CH -->|"rx.recv()"| AGG["task: aggregator"]
    AGG -->|"every 2s"| OUT["stdout\n(report)"]
    CTRL["Ctrl+C"] -->|"cancels token"| TOKEN["CancellationToken"]
    TOKEN -.->|"token.cancelled()"| CPU
    TOKEN -.->|"token.cancelled()"| MEM
    TOKEN -.->|"token.cancelled()"| AGG
```

## Concepts Demonstrated

### `tokio::task::spawn` and `JoinHandle`

Each producer and the aggregator run as independent tasks on Tokio's thread pool. `spawn` returns a `JoinHandle<T>` — a future you can `.await` to get the task's return value or detect panics.

```rust
let handle: JoinHandle<()> = tokio::task::spawn(run_cpu_producer(tx.clone(), token.clone()));
// ... later, during shutdown:
handle.await.expect("task panicked");
```

Collecting handles into a `Vec` lets you await all tasks in a loop during shutdown, guaranteeing every task has exited before the process terminates.

### `tokio::sync::mpsc` — Bounded Channels with Backpressure

```rust
let (tx, rx) = mpsc::channel(256);
```

- **Bounded** — the buffer holds at most 256 messages. When full, `tx.send().await` **suspends** the calling task until space is available. This is backpressure: fast producers can't overwhelm a slow consumer.
- **Multi-producer** — `tx.clone()` gives each producer its own sender. All clones feed the same receiver.
- **Single-consumer** — one `rx` is moved into the aggregator.
- **Closed channel** — when all `Sender` clones are dropped, `rx.recv()` returns `None`, signalling "no more data". Drop your main copy of `tx` if you don't need it!

### `tokio::select!` — Racing Multiple Futures

Every task uses `select!` to listen for both its work and the shutdown signal simultaneously:

```rust
loop {
    tokio::select! {
        biased;  // check shutdown first

        () = token.cancelled() => break,

        () = tokio::time::sleep(interval) => {
            // produce data ...
            tx.send(data).await?;
        }
    }
}
```

`select!` polls all branches; the first to resolve wins and the others are dropped. The `biased;` directive checks branches top-to-bottom instead of randomly — useful to prioritize shutdown over work.

### `CancellationToken` — Cooperative Shutdown

[`tokio_util::sync::CancellationToken`](https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html) is the idiomatic way to signal "please stop" to many tasks:

```rust
let token = CancellationToken::new();

// Give each task a clone:
tokio::task::spawn(run_cpu_producer(tx.clone(), token.clone()));

// When it's time to stop:
token.cancel();  // all token.cancelled() futures resolve immediately
```

It's internally an `Arc` — cloning is cheap. Unlike a `broadcast` channel, there's no message to lose and no buffer to manage.

### `tokio::signal::ctrl_c` — OS Signal Handling

```rust
tokio::signal::ctrl_c().await.expect("failed to listen for ctrl+c");
```

This future resolves on SIGINT (Unix) or the console Ctrl+C event (Windows). It's the trigger that kicks off the shutdown sequence.

### Shutdown Sequence

```mermaid
sequenceDiagram
    participant User
    participant Main
    participant Token
    participant CPU
    participant Memory
    participant Aggregator

    User->>Main: Ctrl+C (SIGINT)
    Main->>Token: token.cancel()
    Token-->>CPU: cancelled() resolves
    Token-->>Memory: cancelled() resolves
    Token-->>Aggregator: cancelled() resolves
    CPU->>CPU: prints "[cpu] shutting down"
    Memory->>Memory: prints "[memory] shutting down"
    Aggregator->>Aggregator: prints "[aggregator] shutting down"
    Main->>CPU: handle.await
    Main->>Memory: handle.await
    Main->>Aggregator: handle.await
    Main->>Main: prints "All tasks exited. Goodbye!"
```

### Windowed Aggregation

The aggregator uses `tokio::time::interval` to tick every 2 seconds. Between ticks, incoming measurements are buffered in an `Accumulator`. On each tick, the buffer is flushed into a statistics report (count, avg, min, max, p90).

```rust
tokio::select! {
    biased;
    () = token.cancelled() => break,
    _ = ticker.tick() => {
        let report = acc.flush();
        println!("{report}");
    }
    msg = rx.recv() => {
        match msg {
            Some(m) => acc.record(m),
            None => break,  // all producers gone
        }
    }
}
```

## Common Gotchas

| Gotcha | Why it bites | Fix |
|---|---|---|
| Forgetting to drop the main `tx` | The aggregator's `rx.recv()` never returns `None` — it hangs forever waiting for senders that will never come | `drop(tx)` after spawning producers |
| Not awaiting `JoinHandle`s | The process exits immediately after `main` returns; spawned tasks get killed mid-flight | Collect handles, await them before exiting |
| Unbounded channels | No backpressure — memory grows without limit under load | Always prefer `mpsc::channel(cap)` |
| Ignoring `JoinError` | Task panics are silently swallowed | `.expect("task panicked")` or log the error |
| Using `select!` without `biased` for shutdown | Shutdown branch may not be checked promptly under high throughput | Add `biased;` or put shutdown branch first |

## Dependencies

| Crate | Role |
|---|---|
| [`tokio`](https://docs.rs/tokio) | Async runtime, task spawning, timers, signals, channels |
| [`tokio-util`](https://docs.rs/tokio-util) | `CancellationToken` for cooperative shutdown |
| [`rand`](https://docs.rs/rand) | Random data generation for the memory producer |

## References

- [Tokio Tutorial](https://tokio.rs/tokio/tutorial) — official getting-started guide
- [Tokio Mini-Redis](https://github.com/tokio-rs/mini-redis) — production-style example project
- [Graceful Shutdown](https://tokio.rs/tokio/topics/shutdown) — Tokio's shutdown patterns guide
- [`tokio::sync` module docs](https://docs.rs/tokio/latest/tokio/sync/index.html) — channels, mutexes, semaphores
- [`CancellationToken` docs](https://docs.rs/tokio-util/latest/tokio_util/sync/struct.CancellationToken.html)

