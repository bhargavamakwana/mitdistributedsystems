use mitdistributedsystems::generated::mapreduce::{PingResponse, Task, TaskType, map_reducer_server::{MapReducer, MapReducerServer}};
use tokio::net::UnixListener;
use tokio_stream::wrappers::{UnixListenerStream};
use tonic::{async_trait, transport::Server};
use tracing_subscriber::{EnvFilter};

pub struct Coordinator;

#[async_trait]
impl MapReducer for Coordinator {
    async fn ping(&self, _request: tonic::Request<()>) -> Result<tonic::Response<PingResponse>, tonic::Status> {
        let response = PingResponse {
            message: "healthy".to_string()
        };

        Ok(tonic::Response::new(response))
    }

    async fn get_task(&self, _request: tonic::Request<()>) -> Result<tonic::Response<Task>, tonic::Status> {
        let task = Task {
            path: "Sample Task Path".to_string(),
            name: "Sample Task Name".to_string(),
            r#type: TaskType::Map as i32
        };

        Ok(tonic::Response::new(task))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info")) // Default level
        )
        .init();

    let socket = "/tmp/mr.sock";
    tracing::info!("Creating Socket...");

    // Clean up before restarting to avoid runtime failure of "Address already in use"
    let _ = std::fs::remove_file(socket);

    let coordinator = Coordinator;
    let server = MapReducerServer::<Coordinator>::new(coordinator);

    tracing::info!("Creating Server Object and initializing Coordinator");
    let incoming = UnixListener::bind(socket)?;
    let incoming_stream = UnixListenerStream::new(incoming);
    tracing::info!("Server listening at: {}", socket);
    Server::builder()
        .add_service(server)
        .serve_with_incoming(incoming_stream)
        .await?;

    Ok(())
}
