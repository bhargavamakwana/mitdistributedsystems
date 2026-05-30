use std::{collections::HashMap, sync::{Arc, Mutex}};
use tonic::{Status, async_trait};
use crate::generated::kvsrv::{Entry, MetaValue, clerk_server::Clerk};

#[derive(Clone, Default)]
pub struct KeyValueServer {
    key_value_store: Arc<Mutex<HashMap<String, MetaValue>>>
}

impl KeyValueServer {
    pub fn new() -> Self {
        Self {
            key_value_store: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl Clerk for KeyValueServer {
    async fn get(&self, request: tonic::Request<::prost::alloc::string::String>
    ) -> std::result::Result<tonic::Response<MetaValue>, tonic::Status> {
        let key = request.into_inner();
        tracing::info!("Received Request for key {}", key);
        let store = self.key_value_store.lock().unwrap();
        let meta_value = store.get(&key);

        match meta_value {
            Some(val) => {
                tracing::info!("Found value {:?} for key {}", val, key);
                Ok(tonic::Response::new(val.clone()))
            },
            None => {
                tracing::info!("No Value found for key {}", key);
                let status = Status::new(tonic::Code::NotFound, "Key Not Found");
                Err(status)
            }
        }
    }

    async fn put(&self, request: tonic::Request<Entry>,
    ) -> std::result::Result<tonic::Response<Entry>, tonic::Status> {
        let entry = request.into_inner();

        let mut store = self.key_value_store.lock().unwrap();
        let meta_value = store.get(&entry.key);

        match meta_value {
            Some(curr_val) => {
                match &entry.meta_value {
                    Some(new_val) => {
                        let new_val_version = new_val.version.parse::<i32>().unwrap();
                        let curr_val_version = curr_val.version.parse::<i32>().unwrap();
                        if new_val_version != curr_val_version {
                            let status = Status::new(tonic::Code::InvalidArgument, "Invalid Version");
                            return Err(status);
                        }
                        let mut new_meta_val = new_val.clone();
                        new_meta_val.version = (curr_val_version + 1).to_string();
                        tracing::info!("Adding Key Value from client {}:{:?}", entry.key, new_meta_val);
                        store.insert(entry.key.clone(), new_meta_val);
                        Ok(tonic::Response::new(entry))
                    },
                    None => {
                        tracing::error!("Unable to add Key Value from client {}:{:?}", entry.key, entry.meta_value);
                        let status = Status::new(tonic::Code::InvalidArgument, "Invalid Version");
                        Err(status)
                    }
                }
            },
            None => {
                match &entry.meta_value {
                    Some(new_val) => {
                        if new_val.version.parse::<i32>().unwrap() > 0 {
                            tracing::error!("Unable to add Key Value from client {}:{:?}", entry.key, entry.meta_value);
                            let status = Status::new(tonic::Code::InvalidArgument, "Invalid Version");
                            return Err(status);
                        }
                        let mut new_meta_val = new_val.clone();
                        new_meta_val.version = 1.to_string();
                        store.insert(entry.key.clone(), new_meta_val);
                        Ok(tonic::Response::new(entry))
                    },
                    None => {
                        tracing::error!("Unable to add Key Value from client {}:{:?}", entry.key, entry.meta_value);
                        let status = Status::new(tonic::Code::InvalidArgument, "Invalid Version");
                        Err(status)
                    }
                }
            }
        }
    }
}
