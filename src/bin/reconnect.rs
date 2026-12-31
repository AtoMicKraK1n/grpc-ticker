use grpc_ticker::proto::{WatchRequest, ticker_client::TickerClient};
use std::time::Duration;
use tonic::transport::Endpoint;

#[tokio::main]
async fn main() {
    let mut last_tick: u64 = std::env::var("START_FROM")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut backoff = Duration::from_millis(200);

    loop {
        match run_once(&mut last_tick).await {
            Ok(()) => {
                eprintln!("stream ended after tick {last_tick}; reconnecting in {backoff:?}");
                backoff = Duration::from_millis(200);
            }
            Err(err) => {
                eprintln!("stream failed after tick {last_tick}: {err}; retrying in {backoff:?}");
                backoff = (backoff * 2).min(Duration::from_secs(5));
            }
        }
        tokio::time::sleep(backoff).await;
    }
}

async fn run_once(last_tick: &mut u64) -> Result<(), Box<dyn std::error::Error>> {
    let channel = Endpoint::from_static("http://127.0.0.1:50051")
        .http2_keep_alive_interval(Duration::from_secs(2))
        .keep_alive_timeout(Duration::from_secs(1))
        .keep_alive_while_idle(true)
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await?;

    let mut client = TickerClient::new(channel);

    let response = client
        .watch(WatchRequest {
            interval_ms: 500,
            filter: None,
            from_tick: *last_tick,
        })
        .await?;

    let mut stream = response.into_inner();
    while let Some(update) = stream.message().await? {
        if *last_tick != 0 && update.tick > *last_tick + 1 {
            eprintln!("GAP: missed {}..={}", *last_tick + 1, update.tick - 1);
        }
        *last_tick = update.tick;
        println!("update: {update:?}");
    }

    Ok(())
}
