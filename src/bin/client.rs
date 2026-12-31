use std::time::Duration;

use grpc_ticker::proto::{
    Filter, FilterPatch, SubscribeRequest, subscribe_request::UpdateType,
    ticker_client::TickerClient,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = TickerClient::connect("http://127.0.0.1:50051").await?;

    // Optional: request_id above the default 4 MiB server decode limit.
    let big_id = std::env::var("BIG_REQUEST_BYTES")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);

    let mode = std::env::args().nth(1).unwrap_or_default();

    let (req_tx, req_rx) = mpsc::channel(4);

    let response = client.subscribe(ReceiverStream::new(req_rx)).await?;
    let mut stream = response.into_inner();

    // Read responses concurrently while this task sends filter updates.
    let reader = tokio::spawn(async move {
        while let Some(update) = stream.message().await? {
            println!("update: {update:?}");
        }
        Ok::<(), tonic::Status>(())
    });

    // 1. Keep only BTC.
    req_tx
        .send(SubscribeRequest {
            request_id: if big_id > 0 {
                "x".repeat(big_id)
            } else {
                "1".into()
            },
            update_type: Some(UpdateType::ReplaceFilter(Filter {
                symbols: vec!["BTC".into()],
                include_snapshot: false,
            })),
        })
        .await?;

    tokio::time::sleep(Duration::from_secs(2)).await;

    if mode == "disconnect" {
        eprintln!("disconnect: exiting without half-close");
        std::process::exit(0);
    }

    // 2. Swap BTC for SOL mid-stream.
    req_tx
        .send(SubscribeRequest {
            request_id: "2".into(),
            update_type: Some(UpdateType::PatchFilter(FilterPatch {
                add_symbols: vec!["SOL".into()],
                remove_symbols: vec!["BTC".into()],
            })),
        })
        .await?;

    tokio::time::sleep(Duration::from_secs(2)).await;

    // 3. Clear filter: receive all labels again.
    req_tx
        .send(SubscribeRequest {
            request_id: "3".into(),
            update_type: Some(UpdateType::ClearAll(true)),
        })
        .await?;

    tokio::time::sleep(Duration::from_secs(2)).await;

    // Half-close request stream. Server sees inbound.message() == Ok(None).
    drop(req_tx);

    match tokio::time::timeout(Duration::from_secs(3), reader).await {
        Ok(result) => {
            result??;
            println!("half-close: response stream ended cleanly");
        }
        Err(_) => {
            println!("half-close TIMEOUT: server kept response stream open");
        }
    }

    Ok(())
}
