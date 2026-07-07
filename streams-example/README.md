# Rust Streams Example

A reactive data pipeline built with [`futures::Stream`](https://docs.rs/futures/latest/futures/stream/trait.Stream.html) and [Tokio](https://tokio.rs). Merges simulated CPU and memory telemetry, windows the data on a 2-second timer, computes summary statistics, and prints reports — all expressed as a single composable stream expression.

## Running

```sh
cargo run
```

Prints three windowed reports at ~2-second intervals, then exits.

## Project Structure

```
src/
├── main.rs      — Pipeline composition
├── cpu.rs       — Mock CPU telemetry stream (~100 Hz)
├── memory.rs    — Mock memory telemetry stream (~40 Hz)
├── data.rs      — Shared enum types (Measurement, Event)
├── stats.rs     — Accumulator + statistics computation
└── streams.rs   — Tick (clock) stream utility
```

## How It Works

### Pipeline Overview

```mermaid
graph
    CPU["cpu_stream()
    ~100 Hz"] -->|".map() → Event"| S1["select()"]
    MEM["memory_stream()
    ~40 Hz"] -->|".map() → Event"| S1
    S1 -->|"Stream‹Event›"| S2["select()"]
    TICK["tick_stream()
    every 2s"] -->|".map() → Event"| S2
    S2 -->|"Stream‹Event›"| SCAN[".scan()"]
    SCAN -->|"Option‹Report›"| FM[".filter_map()"]
    FM -->|"Report"| TAKE[".take(3)"]
    TAKE --> FE[".for_each()
    print + .await"]
```

The full pipeline in `main.rs` reads as one chained expression — no channels, no spawned tasks, no manual polling.

### Creating Streams with `unfold`

[`futures::stream::unfold`](https://docs.rs/futures/latest/futures/stream/fn.unfold.html) takes initial state and an async closure that returns the next item plus new state. `Some((item, next_state))` yields an item; `None` terminates.

**`cpu.rs`** — produces a `CpuReport` every 10 ms:

```rust
pub fn cpu_stream() -> impl Stream<Item = CpuReport> {
    unfold(0, |tick| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let temperature_c = 55.0 + (tick as f32 * 0.15).sin() * 12.0;
        Some((CpuReport { temperature_c, load_avg }, tick + 1))
    })
}
```

**`streams.rs`** — a tick (clock) stream using the same pattern with `()` state:

```rust
pub fn tick_stream(period: Duration) -> impl Stream<Item = ()> {
    unfold((), move |()| async move {
        tokio::time::sleep(period).await;
        Some(((), ()))
    })
}
```

### Unifying Heterogeneous Streams

The CPU and memory streams produce different types. A shared enum brings them under one type before merging:

```rust
enum Measurement {
    Cpu(CpuReport),
    Memory(MemoryReport),
}

enum Event {
    Data(Measurement),
    Tick,
}
```

```rust
cpu_stream().map(|r| Event::Data(Measurement::Cpu(r)))
memory_stream().map(|r| Event::Data(Measurement::Memory(r)))
tick_stream(Duration::from_secs(2)).map(|()| Event::Tick)
```

### Merging with `select`

[`futures::stream::select`](https://docs.rs/futures/latest/futures/stream/fn.select.html) fairly interleaves two streams — polls both and yields whichever is ready. The merged stream ends when **both** inputs are exhausted.

```rust
stream::select(
    stream::select(          // inner: merge CPU + Memory
        cpu_stream().map(…),
        memory_stream().map(…),
    ),
    tick_stream(…).map(…),   // outer: inject clock ticks
)
```

### Windowed Aggregation with `.scan()`

[`.scan()`](https://docs.rs/futures/latest/futures/stream/trait.StreamExt.html#method.scan) carries mutable state across the stream and emits zero or one item per input:

```rust
.scan(initial_state, |state: &mut S, item| -> Future<Option<B>>)
```

- `Some(value)` → yield `value` downstream, keep going
- `None` → terminate the stream

The `Accumulator` collects samples until a `Tick` arrives, then flushes a summary:

```mermaid
stateDiagram-v2
    [*] --> Data
    [*] --> Tick
    Tick --> Accumulator : Tick received
    Data --> Accumulator : Data received
    Accumulator --> Flushing : Emit report, clear buffers
    Accumulator --> Collecting : Keep collecting samples
    Flushing --> filter_map() : Emits `Some(Report)`
    Collecting --> filter_map() : Emits `None`
    filter_map() --> [*] : `None` is filtered out
```

```rust
.scan(Accumulator::new(start), |acc, event| {
    std::future::ready(Some(acc.handle(event)))
})
```

`acc.handle()` returns `Option<StatisticsReport>`:
- `Event::Data(m)` → records the sample, returns `None` (no report yet)
- `Event::Tick` → drains the window, returns `Some(report)`

The outer `Some(...)` wrapper keeps the stream alive; the inner `Option<Report>` is unwrapped next.

### Filtering with `.filter_map()`

After `.scan()`, the stream type is `Stream<Item = Option<StatisticsReport>>`. Most items are `None` (absorbed data samples). `.filter_map()` strips them:

```rust
.filter_map(std::future::ready)   // Option<Report> → Report
```

`std::future::ready` is needed because `.filter_map()` expects an async function.

### Controlling Lifetime with `.take()` and `.for_each()`

```rust
.take(3)                         // stop after 3 reports
.for_each(|report| async move {
    println!("{report}\n");
})
.await;
```

- `.take(n)` — caps the stream at `n` items, then signals completion
- `.for_each()` — consumes each item with a side-effecting async closure; returns a `Future`
- `.await` — drives the whole pipeline; streams are lazy until awaited

## Commented-Out Examples

`main.rs` includes simpler commented-out pipelines that exercise individual combinators:

- **Basic consumption** — `.take(5).for_each(…).await` pulls 5 items from the CPU stream
- **Filtering** — `.filter(|r| ready(r.memory_pct > 60.0))` keeps only high-memory samples

## Combinators Reference

| Combinator | Purpose | Iterator Equivalent |
|---|---|---|
| `unfold(state, async fn)` | Create a stream from an async state machine | `std::iter::successors` |
| `stream::select(a, b)` | Fair interleave of two streams | — |
| `.map(fn)` | Transform each item | `Iterator::map` |
| `.filter(async fn → bool)` | Keep items matching a predicate | `Iterator::filter` |
| `.filter_map(async fn → Option)` | Transform + filter in one step | `Iterator::filter_map` |
| `.scan(state, async fn)` | Stateful fold that emits items over time | `Iterator::scan` |
| `.take(n)` | Stop after `n` items | `Iterator::take` |
| `.for_each(async fn)` | Consume items with side effects | `Iterator::for_each` |

## Dependencies

| Crate | Role |
|---|---|
| [`tokio`](https://docs.rs/tokio) | Async runtime — `sleep`, `Instant`, `#[tokio::main]` |
| [`futures`](https://docs.rs/futures) | Stream trait + combinators (`unfold`, `select`, `StreamExt`) |
| [`rand`](https://docs.rs/rand) | Random data generation for the memory stream |

## References

- [Asynchronous Programming in Rust](https://rust-lang.github.io/async-book/)
- [Tokio Tutorial](https://tokio.rs/tokio/tutorial)
- [`futures::stream` module docs](https://docs.rs/futures/latest/futures/stream/index.html)
- [Stream trait in `futures-core`](https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html)
