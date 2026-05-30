use std::time::Duration;
use hyper_util::rt::TokioIo;
use crate::generated::kvsrv::clerk_client::ClerkClient;
use crate::generated::kvsrv::{Entry, MetaValue};
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum ClerkError {
    VersionMismatch,
    NoKey,
    Maybe, // ErrMaybe
    Other(String),
}

pub async fn client_provider(socket: &str) -> Result<ClerkClient<Channel>, Box<dyn std::error::Error + Send + Sync>> {
    let socket = socket.to_string();
    let channel = Endpoint::from_static("http://[::1]")
        .connect_with_connector(service_fn(move |_: Uri| {
            let socket = socket.clone();
            async move {
                let stream = UnixStream::connect(socket).await?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        }))
        .await?;

    Ok(ClerkClient::new(channel))
}

pub struct Clerk {
    socket_path: String,
    client: Option<ClerkClient<Channel>>,
}

impl Clerk {
    pub fn new(socket_path: &str) -> Self {
        Self {
            socket_path: socket_path.to_string(),
            client: None,
        }
    }

    async fn get_client(&mut self) -> Result<&mut ClerkClient<Channel>, Box<dyn std::error::Error + Send + Sync>> {
        if self.client.is_none() {
            let client = client_provider(&self.socket_path).await?;
            self.client = Some(client);
        }
        Ok(self.client.as_mut().unwrap())
    }

    pub async fn get(&mut self, key: &str) -> Result<MetaValue, ClerkError> {
        loop {
            match self.get_client().await {
                Ok(client) => {
                    let request = tonic::Request::new(key.to_string());
                    match client.get(request).await {
                        Ok(res) => return Ok(res.into_inner()),
                        Err(status) => {
                            if status.code() == tonic::Code::NotFound {
                                return Err(ClerkError::NoKey);
                            }
                            // Other gRPC errors mean we should retry.
                            tracing::warn!("Get failed with status {:?}, retrying...", status);
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!("Failed to establish client connection: {:?}, retrying...", err);
                    self.client = None;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn put(&mut self, key: &str, value: &str, version: &str) -> Result<Entry, ClerkError> {
        let mut retransmitted = false;
        loop {
            match self.get_client().await {
                Ok(client) => {
                    let entry = Entry {
                        key: key.to_string(),
                        meta_value: Some(MetaValue {
                            value: value.to_string(),
                            version: version.to_string(),
                        }),
                    };
                    let request = tonic::Request::new(entry);
                    match client.put(request).await {
                        Ok(res) => return Ok(res.into_inner()),
                        Err(status) => {
                            if status.code() == tonic::Code::InvalidArgument {
                                if retransmitted {
                                    return Err(ClerkError::Maybe);
                                } else {
                                    return Err(ClerkError::VersionMismatch);
                                }
                            }
                            // Transport/connection failures: we will retry
                            tracing::warn!("Put failed with status {:?}, retrying...", status);
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!("Failed to establish client connection: {:?}, retrying...", err);
                    self.client = None;
                }
            }
            retransmitted = true;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
