use kvsrv::generated::kvsrv::clerk_server::ClerkServer;
use kvsrv::server::KeyValueServer;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info")) // Default level
        )
        .init();

    let socket = "/tmp/kvsrv.sock";
    tracing::info!("Creating Socket...");

    // Clean up before restarting to avoid runtime failure of "Address already in use"
    let _ = std::fs::remove_file(socket);

    let key_value_server = KeyValueServer::new();
    let server = ClerkServer::new(key_value_server);
    tracing::info!("Creating Server Object and initializing Server");
    let incoming = UnixListener::bind(socket)?;
    let incoming_stream = UnixListenerStream::new(incoming);
    tracing::info!("Server listening at: {}", socket);

    let (_tx, rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        }
    });

    Server::builder()
        .add_service(server)
        .serve_with_incoming_shutdown(incoming_stream, async {
            rx.await.ok();
        })
        .await?;

    Ok(())
}
