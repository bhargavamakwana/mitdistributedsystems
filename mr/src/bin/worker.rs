use anyhow::Result;
use hyper_util::rt::TokioIo;
use mr::{generated::mapreduce::{SendTaskResponse, Task, TaskType, WorkerId, map_reducer_client::MapReducerClient, send_task_response::Response}, mrapps::{base::MapReduce, wc::WordCount}, utils::mr::{write_map_output_to_file, write_reduce_output_to_file}};
use tokio::net::UnixStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

type MapFn = fn(&str, &str) -> Vec<(String, String)>;
type ReduceFn = fn(&str, Vec<&str>) -> (String, String);

fn proces_task(response: SendTaskResponse, map_fn: MapFn, reduce_fn: ReduceFn) -> Result<Option<Task>> {
    let task = match response.response {
        Some(res) => {
            if let Response::Task(t) = res {
                t
            } else {
                return Ok(None);
            }
        },
        None => return Ok(None),
    };

    let task_type = TaskType::try_from(task.r#type)
        .map_err(|_| anyhow::anyhow!("Invalid task type integer: {}", task.r#type))?;

    match task_type {
        TaskType::Map => {
            if task.path.is_empty() {
                return Ok(Some(task));
            }
            let file_path = &task.path[0];
            let content = std::fs::read_to_string(file_path)?;
            let map_output = map_fn(file_path, &content);
            write_map_output_to_file(&task.id, map_output, task.n_reduce as usize)?;
            Ok(Some(task))
        },
        TaskType::Reduce => {
            let mut kvs: std::collections::HashMap<String, Vec<String>> = std::collections::HashMap::new();
            
            for map_output_file in &task.path {
                if let Ok(content) = std::fs::read_to_string(map_output_file) {
                    for line in content.lines() {
                        if let Some((k, v)) = line.split_once(' ') {
                            kvs.entry(k.to_string()).or_default().push(v.to_string());
                        }
                    }
                }
            }
            
            let mut outputs = vec![];
            for (k, vs) in kvs {
                let values: Vec<&str> = vs.iter().map(|s| s.as_str()).collect();
                outputs.push(reduce_fn(&k, values));
            }
            write_reduce_output_to_file(&task.id, outputs)?;
            Ok(Some(task))
        },
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let app_name = args.get(1).map(|s| s.as_str()).unwrap_or("wc");

    let (map_fn, reduce_fn): (MapFn, ReduceFn) = match app_name {
        "wc" => (WordCount::map, WordCount::reduce),
        // "grep" => (Grep::map, Grep::reduce),
        // "indexer" => (Indexer::map, Indexer::reduce),
        _ => {
            eprintln!("Unknown MapReduce app: {}", app_name);
            std::process::exit(1);
        }
    };

    let socket = "/tmp/mr.sock";
    let channel = Endpoint::from_static("http://[::1]")
    .connect_with_connector(service_fn(move |_: Uri| {
        async move {
            let stream = UnixStream::connect(socket).await?;
            Ok::<_, std::io::Error>(TokioIo::new(stream)) // Wrap the stream here
        }
    }))
    .await?;


    let mut client = MapReducerClient::new(channel);

    loop {
        let task_request = tonic::Request::new(WorkerId{id: "1".to_string()});
        
        let get_task_response = client
            .get_task(task_request)
            .await?.into_inner();
            
        if let Some(task) = proces_task(get_task_response, map_fn, reduce_fn)? {
            println!("Processed Task ID: {}, Type: {}", task.id, task.r#type);
            let task_completion_request = tonic::Request::new(task);
            client
                .send_task_status(task_completion_request)
                .await?;
        } else {
            tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        }
    }
}
