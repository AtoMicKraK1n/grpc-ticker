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

    let mut count = 0;
    while let Some(update) = stream.message().await? {
        println!("update: {update:?}");
        count += 1;
        if count >= 5 {
            break;
        }
    }

    Ok(())
}
