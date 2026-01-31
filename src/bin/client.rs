use hyper_util::rt::TokioIo;
use mitdistributedsystems::generated::mapreduce::{map_reducer_client::{MapReducerClient}};
use tokio::net::UnixStream;
use tonic::transport::{Endpoint, Uri};
use tower::service_fn;

pub struct Worker;


#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
        let request = tonic::Request::new(());
        let status = client
            .ping(tonic::Request::new(()))
            .await.unwrap();
        println!("status obtained {:?}", status);
        let task = client.get_task(request)
            .await
            .unwrap()
            ;
        println!("task obtained {:?}", task);
    }
}
