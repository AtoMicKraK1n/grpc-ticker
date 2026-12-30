use std::time::{Duration, SystemTime, UNIX_EPOCH};

use grpc_ticker::proto::{
    ticker_server::{Ticker, TickerServer},
    SubscribeRequest, Update, WatchRequest,
};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Server, Request, Response, Status};

struct MyTicker {
    bus: broadcast::Sender<Update>,
}

#[tonic::async_trait]
impl Ticker for MyTicker {
    type WatchStream = ReceiverStream<Result<Update, Status>>;
    type SubscribeStream = ReceiverStream<Result<Update, Status>>;

    async fn watch(
        &self,
        _request: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let mut rx = self.bus.subscribe();
        let (out_tx, out_rx) = mpsc::channel(8);

        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(u) => {
                        if out_tx.send(Ok(u)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        eprintln!("client lagged, missed {n}");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(out_rx)))
    }

    async fn subscribe(
        &self,
        _request: Request<tonic::Streaming<SubscribeRequest>>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented("exercise 3: bidirectional subscribe"))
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

    let (bus, _) = broadcast::channel(8);
    let producer_bus = bus.clone();
    tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(500));
        let mut tick = 0u64;
        loop {
            timer.tick().await;
            tick += 1;
            let _ = producer_bus.send(Update {
                tick,
                label: "tick".to_string(),
                timestamp: now_millis(),
            });
        }
    });

    Server::builder()
        .add_service(TickerServer::new(MyTicker { bus }))
        .serve(addr)
        .await?;

    Ok(())
}
