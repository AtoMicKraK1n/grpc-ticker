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

## Exercise 1 — server streaming with a bounded channel

`Watch` creates a bounded `tokio::sync::mpsc::channel(8)`, spawns a producer task
that ticks every `interval_ms`, and returns `ReceiverStream::new(rx)` as the gRPC
response stream. The client reads with `stream.message().await`.

Client disconnect is detected when the producer's `send` returns `Err` because the
receiver was dropped.

## Exercise 2 — slow consumer policies

Test setup: client sleeps 2s between reads while the server produces ticks faster.

| Policy | Producer | Slow consumer | Others |
| --- | --- | --- | --- |
| Blocking `send().await` (default) | Stalls when the 8-slot channel is full; tick rate follows the consumer | Receives every update, just later | Backpressure propagates to whatever shares the producer |
| `try_send` + disconnect | Never blocks; keeps tick cadence | On `TrySendError::Full` the server breaks and drops `tx`, ending the stream | Per-connection, so other streams are unaffected |
| Shared `broadcast` | Never blocks; drops oldest when ring is full | Receives `RecvError::Lagged(n)`, learns how many updates it missed, skips them | Fast subscribers are unaffected; one slow subscriber cannot stall them |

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

### Policy tradeoff

Blocking `send` protects data and memory but couples producer speed to consumers.
`try_send` protects producer cadence but sacrifices slow consumers. `broadcast`
models fan-out to many subscribers and makes lag explicit, at the cost of dropping
old updates. These are the same choices a streaming proxy makes.

## Commit history

- `4900975` feat: server streaming ticker watch (blocking send baseline)
- `75ad53c` feat(ticker): disconnect slow consumer on full queue (`try_send`)
- `3b3724d` feat(ticker): fan out ticks with broadcast lag reporting
- `0def45d` refactor(ticker): restore blocking send as default

## Next

Exercise 3: bidirectional `Subscribe`. Client sends filter updates mid-stream;
server uses `tokio::select!` over inbound messages and its ticker. Client must
drive the request stream and read responses concurrently.
