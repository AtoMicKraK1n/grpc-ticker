# grpc-ticker

Learning project for gRPC streaming in Rust with tonic 0.14. Built as a local test
harness for the concurrency and flow-control patterns a Yellowstone (Solana Geyser)
gRPC client needs.

## Layout

- `proto/ticker.proto` — `Ticker` service with `Watch` (server streaming) and
  `Subscribe` (bidirectional, next exercise).
- `src/lib.rs` — generated proto module shared by both binaries.
- `src/bin/server.rs` — server and slow-consumer policies.
- `src/bin/client.rs` — streaming client.

## Run

Terminal 1:

```bash
cargo run --bin server
```

Server listens on `127.0.0.1:50051`.

Terminal 2:

```bash
cargo run --bin client
```

### Observations

- With blocking `send`, the 2s client sleep slowed the producer's tick rate. That
  is backpressure working: no data lost, producer paced by consumer.
- `try_send` distinguishes two cases: `Full` (consumer too slow, queue full) and
  `Closed` (consumer gone). A client that exits after N updates produces `Closed`,
  not `Full`. A client that exits and a client that lags are different failures.
- The 8-slot channel is not the only buffer. The HTTP/2 flow-control window
  (roughly 64 KiB by default) absorbs many small updates before the channel fills.
  To observe `Full` quickly, shrink the client receive window with
  `Endpoint::initial_stream_window_size(256)` or send larger messages.
- With shared `broadcast`, the producer tick continued at 500ms. The slow client
  logged `client lagged, missed n`; a fast client kept receiving every tick. The
  broadcast experiment uses a global 500ms producer and ignores `interval_ms`.
- Bidirectional streaming needs two concurrent jobs on each side. The server uses
  `tokio::select!` over `inbound.message()` and `timer.tick()`. The client spawns a
  reader task for response messages while the main task sends filter updates. If
  the client reads and writes in one sequential loop, it cannot change filters
  mid-stream.
- The client request stream is built from `tokio::sync::mpsc` plus
  `ReceiverStream` and passed to `client.subscribe(ReceiverStream::new(req_rx))`.
  Filter updates sent through `req_tx` are applied by the server on the next tick.
- `tokio::select!` cancels the losing branch for that loop iteration. Tonic's
  `Streaming::message()` polls the stream with `poll_fn` over `poll_next`, so
  dropping the pending message future while the timer wins is cancel-safe.
- `ReplaceFilter`, `PatchFilter`, and `ClearAll` change the active symbol set
  mid-stream. Observed output follows the change: BTC-only, then SOL-only after the
  patch, then all labels after clear. Empty filter means all labels pass;
  `include_snapshot` is currently ignored.
- Dropping `req_tx` half-closes the request stream. The server gets
  `Ok(None)` from `inbound.message()`, breaks, drops `tx`, and the response stream
  ends cleanly. This is different from a dead client: disconnect shows up as a
  `send` error on output, not as a stream end.
- Half-close and disconnect are different signals. Half-close sends END_STREAM on
  the request direction only. The client keeps reading responses and the server
  sees `Ok(None)`. A wrapped `tokio::time::timeout` around the reader confirms the
  response stream ends instead of hanging.
- An abrupt exit (`std::process::exit`, Ctrl-C) skips destructors and closes the
  connection. The server logs `inbound error: ... h2 protocol error ... broken
  pipe`, or an output `send` error. The exact log can race because `select!` picks
  whichever branch is ready first; both mean the connection is gone.
- Client supports `cargo run --bin client disconnect` to exit without half-close.
- Design choice for the ticker: half-close ends the session. A long-lived
  bidirectional feed could instead interpret half-close as "no more requests,
  keep streaming responses". Pick one and state it, because clients depend on it.

### Policy tradeoff

Blocking `send` protects data and memory but couples producer speed to consumers.
`try_send` protects producer cadence but sacrifices slow consumers. `broadcast`
models fan-out to many subscribers and makes lag explicit, at the cost of dropping
old updates. These are the same choices a streaming proxy makes.
