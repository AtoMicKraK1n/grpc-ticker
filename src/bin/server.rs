use std::{
    collections::{HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use grpc_ticker::proto::{
    SubscribeRequest, Update, WatchRequest,
    subscribe_request::UpdateType,
    ticker_server::{Ticker, TickerServer},
};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, transport::Server};

const RING_CAP: usize = 64;

struct TickerState {
    ring: Mutex<VecDeque<Update>>,
    bus: broadcast::Sender<Update>,
}
struct MyTicker {
    state: Arc<TickerState>,
    drop_at: u64,
}

#[tonic::async_trait]
impl Ticker for MyTicker {
    type WatchStream = ReceiverStream<Result<Update, Status>>;
    type SubscribeStream = ReceiverStream<Result<Update, Status>>;

    async fn watch(
        &self,
        request: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let req = request.into_inner();
        let from_tick = req.from_tick;
        let mut bus_rx = self.state.bus.subscribe();
        let (tx, rx) = mpsc::channel(8);

        // Snapshot ring after subscribing so no live tick falls between.
        let replay: Vec<Update> = if from_tick > 0 {
            let ring = self.state.ring.lock().unwrap();
            ring.iter()
                .filter(|u| u.tick > from_tick)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };

        let drop_at = self.drop_at;

        tokio::spawn(async move {
            let mut last_sent = from_tick;

            for update in replay {
                last_sent = update.tick;
                if tx.send(Ok(update)).await.is_err() {
                    return;
                }
                if drop_at > 0 && last_sent == drop_at {
                    eprintln!("simulated drop at tick {last_sent}");
                    return;
                }
            }

            loop {
                match bus_rx.recv().await {
                    Ok(update) => {
                        if update.tick <= last_sent {
                            continue; // already replayed
                        }
                        last_sent = update.tick;
                        if tx.send(Ok(update)).await.is_err() {
                            break;
                        }
                        if drop_at > 0 && last_sent == drop_at {
                            eprintln!("simulated drop at tick {last_sent}");
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        eprintln!("watch lagged, missed {n}");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn subscribe(
        &self,
        request: Request<tonic::Streaming<SubscribeRequest>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(8);

        let mut timer = tokio::time::interval(Duration::from_millis(500));
        let mut symbols: HashSet<String> = HashSet::new();
        let labels = ["BTC", "ETH", "SOL"];

        tokio::spawn(async move {
            let mut tick: u64 = 0;

            loop {
                tokio::select! {
                    msg = inbound.message() => {
                        match msg {
                            Ok(Some(req)) => {
                                let _request_id = req.request_id;
                                match req.update_type {
                                    Some(UpdateType::ReplaceFilter(filter)) => {
                                        symbols = filter.symbols.into_iter().collect();
                                    }
                                    Some(UpdateType::PatchFilter(patch)) => {
                                        for symbol in patch.add_symbols {
                                            symbols.insert(symbol);
                                        }
                                        for symbol in patch.remove_symbols {
                                            symbols.remove(&symbol);
                                        }
                                    }
                                    Some(UpdateType::ClearAll(_)) => symbols.clear(),
                                    None => {}
                                }
                            }
                            Ok(None) => {
                                eprintln!("half-close: client closed request stream");
                                break;
                            }
                            Err(status) => {
                                eprintln!("inbound error: {status}");
                                break;
                            }
                        }
                    }
                    _ = timer.tick() => {
                        tick += 1;
                        let label = labels[(tick as usize - 1) % labels.len()].to_string();

                        // Empty filter means all labels pass.
                        if !symbols.is_empty() && !symbols.contains(&label) {
                            continue;
                        }

                        let update = Update {
                            tick,
                            label,
                            timestamp: now_millis(),
                        };

                        // Backpressure: waits for room, breaks if client gone.
                        if tx.send(Ok(update)).await.is_err() {
                            eprintln!("disconnect: response receiver gone");
                            break;
                        }
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

fn spawn_producer(state: Arc<TickerState>) {
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(500));
        let labels = ["BTC", "ETH", "SOL"];
        let mut tick: u64 = 0;

        loop {
            timer.tick().await;
            tick += 1;
            let update = Update {
                tick,
                label: labels[(tick as usize - 1) % labels.len()].to_string(),
                timestamp: now_millis(),
            };

            {
                let mut ring = state.ring.lock().unwrap();
                if ring.len() == RING_CAP {
                    ring.pop_front();
                }
                ring.push_back(update.clone());
            }
            let _ = state.bus.send(update);
        }
    });
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:50051".parse()?;

    let (bus, _) = broadcast::channel(RING_CAP);
    let state = Arc::new(TickerState {
        ring: Mutex::new(VecDeque::with_capacity(RING_CAP)),
        bus,
    });
    spawn_producer(state.clone());

    let drop_at = std::env::var("DROP_AT_TICK")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    // Keep the default 4 MiB decode limit. Oversized messages fail per RPC.
    // Raise per service if needed with: .max_decoding_message_size(6 * 1024 * 1024)
    Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(2)))
        .http2_keepalive_timeout(Some(Duration::from_secs(1)))
        .add_service(TickerServer::new(MyTicker { state, drop_at }))
        .serve(addr)
        .await?;

    Ok(())
}
