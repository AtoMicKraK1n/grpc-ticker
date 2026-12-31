# grpc-ticker

Learning project for gRPC streaming in Rust with tonic 0.14. Built as a local test
harness for the concurrency and flow-control patterns a Yellowstone (Solana Geyser)
gRPC client needs.

## Layout

- `proto/ticker.proto` — `Ticker` service: `Watch` (server streaming with resume)
  and `Subscribe` (bidirectional filter stream).
- `src/lib.rs` — generated proto module shared by the binaries.
- `src/bin/server.rs` — server, shared ticker bus, resume ring, limits.
- `src/bin/client.rs` — bidirectional client: filters, half-close, disconnect,
  oversized request hook.
- `src/bin/reconnect.rs` — `Watch` client: reconnect, backoff, gap detection.

## Run

Server:

```bash
cargo run --bin server
```

Listens on `127.0.0.1:50051`.

Clients:

```bash
cargo run --bin client              # filters mid-stream, then half-close
cargo run --bin client disconnect   # exit without half-close
cargo run --bin reconnect           # Watch with reconnect/resume
```

Test flags:

```bash
DROP_AT_TICK=20 cargo run --bin server            # end stream at tick 20
START_FROM=1 cargo run --bin reconnect            # old resume point, expects GAP
BIG_REQUEST_BYTES=5000000 cargo run --bin client  # exceed 4 MiB decode limit
```

Reconnect resume check: run server with `DROP_AT_TICK=20`, then `reconnect`.
Expect drop at tick 20, reconnect from 20, ticks 21+ with no `GAP`.

Keepalive check:

```bash
pid=$(pgrep -f 'target/debug/server')
date +%s.%N; kill -STOP "$pid"   # client logs KeepAliveTimedOut within ~3s
date +%s.%N; kill -CONT "$pid"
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
- Reconnect with resume uses `from_tick` on `WatchRequest`. Semantics: replay
  ticks strictly greater than `from_tick`. `from_tick = 0` means live only, so a
  fresh client does not receive the existing ring.
- The server keeps shared state: a `VecDeque` ring of the last 64 updates plus a
  broadcast bus, fed by one global 500ms producer. A connection subscribes to the
  bus first, then snapshots the ring for replay, then skips live ticks already
  replayed with `tick <= last_sent`. Subscribe to bus before snapshot, or a tick
  can fall between replay and live.
- The ring only covers 64 ticks. A resume point older than the ring cannot be
  fully replayed; the server sends what it still has. With the server near tick
  200, `START_FROM=1` produced `GAP: missed 2..=145` and replayed from tick 146.
  This is expected, not a bug. Beyond the ring window you need history storage or
  backfill, the same limit as a short `from_slot` buffer.
- The client detects gaps with `update.tick > last_tick + 1` and logs
  `GAP: missed A..=B`. On drop it reconnects with `from_tick = last_tick`.
  Backoff starts at 200ms, doubles per failed attempt, caps at 5s, and resets
  after a clean stream end.
- `DROP_AT_TICK=20` simulates a transient server-side drop by ending the stream
  after tick 20. Client reconnects from 20 and receives 21, 22, ... with no gap.
- HTTP/2 keepalive detects frozen or dead peers that TCP alone leaves open.
  `SIGSTOP` on the server keeps the socket alive, so without keepalive
  `stream.message().await` would hang forever. Keepalive sends HTTP/2 PING frames
  and kills the connection when no ACK arrives within the timeout.
- Client API: `Endpoint::http2_keep_alive_interval(2s)`,
  `keep_alive_timeout(1s)`, `keep_alive_while_idle(true)`, and `connect_timeout(2s)`.
  Server builder API: `http2_keepalive_interval(Some(2s))` and
  `http2_keepalive_timeout(Some(1s))`. Server names drop the underscore; client
  names keep it.
- Detection latency is bounded by interval plus timeout. With 2s + 1s, a frozen
  server is noticed in at most about 3s. First active-stream error was a broken
  pipe after h2 tore down the socket; subsequent reconnect attempts reported
  `KeepAliveTimedOut`. Production values are usually 15-30s; very aggressive PINGs
  can be rejected by proxies.
- Server-side keepalive does the same in reverse: it detects frozen or vanished
  clients and frees their resources.
- Resuming after `SIGCONT` exposed `tokio::time::interval` default
  `MissedTickBehavior::Burst`. A 43.5s pause equals about 87 missed 500ms
  intervals, so catch-up ticks fired at once with the same timestamp. The 64-slot
  ring kept the newest ticks (86..149) and evicted 64..85. The client, reconnecting
  after its 5s backoff, requested `from_tick = 63`, logged `GAP: missed 64..=85`,
  then replayed 86 onward.
- A real network partition keeps the server producing instead of freezing it, but
  the ring math is the same: outage longer than 64 ticks (32s) outruns the ring and
  produces a gap. Mitigations: larger ring, `MissedTickBehavior::Delay` or `Skip`
  to avoid burst catch-up, faster reconnect, or backfill from history.
- Tonic's default decode limit is 4 MiB = 4,194,304 bytes per message. The encode
  limit defaults to `usize::MAX`. The limit sits on the receiver: server decodes
  requests, client decodes responses.
- `BIG_REQUEST_BYTES=5000000 cargo run --bin client` sends a 5,000,000-byte
  `request_id`. Server logs `code: 'Out of range'` with
  `Error, decoded message length too large: found N bytes, the limit is: 4194304
  bytes`. One oversized message fails the whole RPC and kills the stream.
- Raising the limit is per service: `TickerServer::new(...)` or
  `TickerClient::new(channel)` then `.max_decoding_message_size(n)`. The other
  direction can be capped with `.max_encoding_message_size(n)`. Tested raising the
  server to 6 MiB = 6,291,456 bytes; the 5,000,000-byte request was accepted.
- Final code keeps the default 4 MiB limit and the `BIG_REQUEST_BYTES` hook for
  retesting. Raised limits are a deliberate tradeoff: each in-flight message can
  allocate up to the limit. For Yellowstone, large account payloads arrive as
  responses, so the client decode limit is the one usually raised.

### Policy tradeoff

Blocking `send` protects data and memory but couples producer speed to consumers.
`try_send` protects producer cadence but sacrifices slow consumers. `broadcast`
models fan-out to many subscribers and makes lag explicit, at the cost of dropping
old updates. These are the same choices a streaming proxy makes.
