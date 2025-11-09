use async_trait::async_trait;
use tribbler::err::{TribResult, TribblerError};
use tribbler::rpc::trib_storage_client::TribStorageClient;
use tribbler::rpc::{self, Clock};
use tribbler::storage::{KeyList, KeyString, KeyValue, List, Pattern};

#[derive(Clone)]
pub struct StorageClient {
    pub addr: String, // this is the address of the server
}

impl StorageClient {
    /// Creates a new StorageClient with the given server address.
    pub fn new(addr: &str) -> Self {
        Self {
            addr: addr.to_string(),
        }
    }
}

#[async_trait]
impl KeyString for StorageClient {
    /// Gets a value. If no value set, return [None]
    async fn get(&self, key: &str) -> TribResult<Option<String>> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut storage_client) => {
                let r = storage_client
                    .get(rpc::Key {
                        key: key.to_string(),
                    })
                    .await;
                match r {
                    Ok(resp) => {
                        let string_val = resp.into_inner().value;
                        if string_val.is_empty() {
                            // Empty value can never be stored through set function
                            // Ref: line 123 of storage.rs
                            // but have to do this because server returns a Result<>
                            // whereas this client can return Option<>
                            Ok(None)
                        } else {
                            Ok(Some(string_val))
                        }
                    }
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }
    /// Set kv.key to kv.value. return true when no error.
    async fn set(&self, kv: &KeyValue) -> TribResult<bool> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .set(rpc::KeyValue {
                        key: kv.key.clone(),
                        value: kv.value.clone(),
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(resp.into_inner().value),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }
    /// List all the keys of non-empty pairs where the key matches
    /// the given pattern.
    async fn keys(&self, p: &Pattern) -> TribResult<List> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .keys(rpc::Pattern {
                        prefix: p.prefix.clone(),
                        suffix: p.suffix.clone(),
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(List(resp.into_inner().list)),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }
}

#[async_trait]
impl KeyList for StorageClient {
    /// Get the list. Empty if not set.
    async fn list_get(&self, key: &str) -> TribResult<List> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .list_get(rpc::Key {
                        key: key.to_string(),
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(List(resp.into_inner().list)),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }

    /// Append a string to the list. return true when no error.
    async fn list_append(&self, kv: &KeyValue) -> TribResult<bool> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .list_append(rpc::KeyValue {
                        key: kv.key.clone(),
                        value: kv.value.clone(),
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(resp.into_inner().value),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }

    /// Removes all elements that are equal to `kv.value` in list `kv.key`
    /// returns the number of elements removed.
    async fn list_remove(&self, kv: &KeyValue) -> TribResult<u32> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .list_remove(rpc::KeyValue {
                        key: kv.key.clone(),
                        value: kv.value.clone(),
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(resp.into_inner().removed),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }

    /// List all the keys of non-empty lists, where the key matches
    /// the given pattern.
    async fn list_keys(&self, p: &Pattern) -> TribResult<List> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .list_keys(rpc::Pattern {
                        prefix: p.prefix.clone(),
                        suffix: p.suffix.clone(),
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(List(resp.into_inner().list)),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }
}

#[async_trait]
impl tribbler::storage::Storage for StorageClient {
    /// Returns an auto-incrementing clock. The returned value of each call will
    /// be unique, no smaller than `at_least`, and strictly larger than the
    /// value returned last time, unless it was [u64::MAX]
    async fn clock(&self, at_least: u64) -> TribResult<u64> {
        match TribStorageClient::connect(self.addr.clone()).await {
            Ok(mut client) => {
                let r = client
                    .clock(Clock {
                        timestamp: at_least,
                    })
                    .await;
                match r {
                    Ok(resp) => Ok(resp.into_inner().timestamp),
                    Err(e) => Err(Box::new(TribblerError::Unknown(e.to_string()))),
                }
            }
            Err(e) => Err(Box::new(TribblerError::RpcError(e.to_string()))),
        }
    }
}
