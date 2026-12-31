use std::{
    collections::HashSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use grpc_ticker::proto::{
    SubscribeRequest, Update, WatchRequest,
    subscribe_request::UpdateType,
    ticker_server::{Ticker, TickerServer},
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, transport::Server};

#[derive(Default)]
struct MyTicker;

#[tonic::async_trait]
impl Ticker for MyTicker {
    type WatchStream = ReceiverStream<Result<Update, Status>>;
    type SubscribeStream = ReceiverStream<Result<Update, Status>>;

    async fn watch(
        &self,
        request: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let req = request.into_inner();
        let interval_ms = if req.interval_ms == 0 {
            1000
        } else {
            req.interval_ms
        };

        let (tx, rx) = mpsc::channel(8);

        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_millis(interval_ms));
            let mut tick: u64 = 0;

            loop {
                timer.tick().await;
                tick += 1;

                let update = Update {
                    tick,
                    label: "tick".to_string(),
                    timestamp: now_millis(),
                };

                // Blocks when channel full. Err means client dropped receiver.
                if tx.send(Ok(update)).await.is_err() {
                    break;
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

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:50051".parse()?;

    Server::builder()
        .add_service(TickerServer::new(MyTicker))
        .serve(addr)
        .await?;

    Ok(())
}
