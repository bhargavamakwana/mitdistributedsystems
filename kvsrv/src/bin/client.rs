use kvsrv::generated::kvsrv::{Entry, MetaValue};
use kvsrv::client::client_provider;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().collect();
    
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info")) // Default level
        )
        .init();
    let operation = args.get(1).map(|s| s.as_str()).unwrap();
    let entry_str = args.get(2).map(|s| s.as_str()).unwrap();
    let ops_vec: Vec<&str> = entry_str.split(",").collect();
    let (key, value) = (ops_vec[0], ops_vec[1]);
    tracing::info!("Received {} request for key {} value {}", operation, key, value);

    let mut client = client_provider("/tmp/kvsrv.sock").await?;

    if operation.to_lowercase() == "get" {
        let meta_value = client
            .get(tonic::Request::new(key.to_string())).await?.into_inner();
        tracing::info!("Found Key Value {}: {:?}", key, meta_value);
    } else if operation.to_lowercase() == "put" {
        let get_response = client
            .get(tonic::Request::new(key.to_string())).await;
        let mut meta_value = MetaValue {
            value: value.to_string(),
            version: "0".to_string()
        };
        if get_response.is_ok() {
            meta_value = get_response.unwrap().into_inner();
            meta_value.value = value.to_string();
        }
        tracing::info!("Found Key Value {}: {:?}", key, meta_value);
        let entry = Entry {
            key: key.to_string(),
            meta_value: Some(meta_value)
        };
        let request = tonic::Request::new(entry);
        let put_entry = client
            .put(request)
            .await?.into_inner();
        tracing::info!("Replaced Key Value {}: {:?}", put_entry.key, put_entry.meta_value);
    }

    Ok(())
}
