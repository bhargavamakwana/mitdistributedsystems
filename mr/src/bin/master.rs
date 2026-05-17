use std::{collections::HashMap, sync::{Arc, Mutex}};

use mr::{generated::mapreduce::{PingResponse, SendTaskResponse, Task, WorkerId, map_reducer_server::{MapReducer, MapReducerServer}, send_task_response::Response}, utils::{mr::get_files, task::{MapReduceQueue, task_assigner, task_creater, task_updater}}};
use tokio::net::UnixListener;
use tokio_stream::wrappers::{UnixListenerStream};
use tonic::{async_trait, transport::Server};
use tracing_subscriber::{EnvFilter};

pub struct Coordinator {
    // Wrap inside Arc and Mutex to allow multiple parallel gRPC requests
    // to safely lock and update the queues concurrently.
    pub map_queue: Arc<Mutex<MapReduceQueue>>,
    pub reduce_queue: Arc<Mutex<MapReduceQueue>>,
}

impl Coordinator {
    pub fn new(paths: Vec<String>) -> Self {
    let mut map_queue: MapReduceQueue = HashMap::new();
    let reduce_queue: MapReduceQueue = HashMap::new();

    // Fetch Paths and Fill Map Queue
    task_creater(&mut map_queue, paths);
        Coordinator { 
            map_queue: Arc::new(Mutex::new(map_queue)), 
            reduce_queue: Arc::new(Mutex::new(reduce_queue)),
        }
    }
}

/// Implement MapReducer for Coordinator which will act according to the implementations in this
/// code. Furthermore, master will act as server for workers making decisions for them
#[async_trait]
impl MapReducer for Coordinator {
    async fn ping(&self, _request: tonic::Request<()>) -> Result<tonic::Response<PingResponse>, tonic::Status> {
        let response = PingResponse {
            message: "healthy".to_string()
        };

        Ok(tonic::Response::new(response))
    }

    async fn send_task_status(&self, request: tonic::Request<Task>,) -> std::result::Result<tonic::Response<()>, tonic::Status> {
        let task = request.into_inner();
        // process the task completion response
        let mut map_q = self.map_queue.lock().unwrap();
        let mut reduce_q = self.reduce_queue.lock().unwrap();

        let _res = task_updater(task, &mut map_q, &mut reduce_q);
        Ok(tonic::Response::new(()))
    }

    async fn get_task(&self, request: tonic::Request<WorkerId>,) -> std::result::Result<tonic::Response<SendTaskResponse>, tonic::Status> {
        println!("Received Task Request from worker {:?}", request.get_ref());
        // Safely lock the shared queues across thread boundaries
        let mut map_q = self.map_queue.lock().unwrap();
        let mut reduce_q = self.reduce_queue.lock().unwrap();

        let res = task_assigner(&mut map_q, &mut reduce_q);

        let response: SendTaskResponse = match res {
            Some(t) => SendTaskResponse { response: Some(Response::Task(t)) },
            None => SendTaskResponse { response: None }
        };
        Ok(tonic::Response::new(response))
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

    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("Usage: {} <file pattern (e.g. 'pg-*.txt')>", args[0]);
        std::process::exit(1);
    }
    
    let pattern = &args[1];
    let paths = get_files(pattern);
    
    if paths.is_empty() {
        eprintln!("No files found matching pattern: {}", pattern);
        std::process::exit(1);
    }

    let coordinator = Coordinator::new(paths);
    let map_queue_ref = coordinator.map_queue.clone();
    let reduce_queue_ref = coordinator.reduce_queue.clone();

    let server = MapReducerServer::<Coordinator>::new(coordinator);

    tracing::info!("Creating Server Object and initializing Coordinator");
    let incoming = UnixListener::bind(socket)?;
    let incoming_stream = UnixListenerStream::new(incoming);
    tracing::info!("Server listening at: {}", socket);

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
            let mq = map_queue_ref.lock().unwrap();
            let rq = reduce_queue_ref.lock().unwrap();
            if mr::utils::task::is_done(&mq, &rq) {
                tracing::info!("All tasks completed! Shutting down master...");
                let _ = tx.send(());
                break;
            }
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
