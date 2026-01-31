pub mod mapreduce {
    tonic::include_proto!("mapreduce");
}

pub mod generated;

#[tokio::main]
async fn main() {
    println!("Hello, world!");
}
