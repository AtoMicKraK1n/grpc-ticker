use grpc_ticker::proto::{ticker_client::TickerClient, WatchRequest};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = TickerClient::connect("http://127.0.0.1:50051").await?;

    let request = WatchRequest {
        interval_ms: 500,
        filter: None,
    };

    let response = client.watch(request).await?;
    let mut stream = response.into_inner();

    // Slow consumer: one read every 2s.
    while let Some(update) = stream.message().await? {
        println!("update: {update:?}");
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }

    Ok(())
}
