use std::time::{Duration, SystemTime, UNIX_EPOCH};

use grpc_ticker::proto::{
    ticker_server::{Ticker, TickerServer},
    SubscribeRequest, Update, WatchRequest,
};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{transport::Server, Request, Response, Status};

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

                eprintln!("tick {tick} produced");
                // Never blocks. Full means slow consumer, Closed means client gone.
                match tx.try_send(Ok(update)) {
                    Ok(()) => eprintln!("tick {tick} sent"),
                    Err(TrySendError::Full(_)) => {
                        eprintln!("tick {tick} FULL, disconnect");
                        break;
                    }
                    Err(TrySendError::Closed(_)) => {
                        eprintln!("tick {tick} closed, client gone");
                        break;
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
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

    Server::builder()
        .add_service(TickerServer::new(MyTicker))
        .serve(addr)
        .await?;

    Ok(())
}
