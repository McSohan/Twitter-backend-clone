use async_trait::async_trait;
use tribbler::rpc::trib_storage_server::TribStorage;
use tribbler::rpc::{Bool, Clock, Key, KeyValue, ListRemoveResponse, Pattern, StringList, Value};
use tribbler::storage::Storage;

pub struct StorageServer {
    pub storage: Box<dyn Storage>,
    // use the storage given to us - we call its functions directly
}

#[async_trait]
impl TribStorage for StorageServer {
    async fn get(
        &self,
        request: tonic::Request<Key>,
    ) -> Result<tonic::Response<Value>, tonic::Status> {
        let key = request.into_inner().key;
        match self.storage.get(&key).await {
            Ok(Some(value)) => Ok(tonic::Response::new(Value { value })),
            Ok(None) => Ok(tonic::Response::new(Value {
                value: String::new(),
            })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn set(
        &self,
        request: tonic::Request<KeyValue>,
    ) -> Result<tonic::Response<Bool>, tonic::Status> {
        let kv = request.into_inner();
        match self
            .storage
            .set(&tribbler::storage::KeyValue {
                key: kv.key,
                value: kv.value,
            })
            .await
        {
            Ok(success) => Ok(tonic::Response::new(Bool { value: success })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn keys(
        &self,
        request: tonic::Request<Pattern>,
    ) -> Result<tonic::Response<StringList>, tonic::Status> {
        let pattern = request.into_inner();
        match self
            .storage
            .keys(&tribbler::storage::Pattern {
                prefix: pattern.prefix,
                suffix: pattern.suffix,
            })
            .await
        {
            Ok(list) => Ok(tonic::Response::new(StringList { list: list.0 })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn list_get(
        &self,
        request: tonic::Request<Key>,
    ) -> Result<tonic::Response<StringList>, tonic::Status> {
        let key = request.into_inner().key;
        match self.storage.list_get(&key).await {
            Ok(list) => Ok(tonic::Response::new(StringList { list: list.0 })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn list_append(
        &self,
        request: tonic::Request<KeyValue>,
    ) -> Result<tonic::Response<Bool>, tonic::Status> {
        let kv = request.into_inner();
        log::info!("SERVER received {:?}", kv);
        match self
            .storage
            .list_append(&tribbler::storage::KeyValue {
                key: kv.key,
                value: kv.value,
            })
            .await
        {
            Ok(success) => Ok(tonic::Response::new(Bool { value: success })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn list_remove(
        &self,
        request: tonic::Request<KeyValue>,
    ) -> Result<tonic::Response<ListRemoveResponse>, tonic::Status> {
        let kv = request.into_inner();
        match self
            .storage
            .list_remove(&tribbler::storage::KeyValue {
                key: kv.key,
                value: kv.value,
            })
            .await
        {
            Ok(removed) => Ok(tonic::Response::new(ListRemoveResponse { removed })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn list_keys(
        &self,
        request: tonic::Request<Pattern>,
    ) -> Result<tonic::Response<StringList>, tonic::Status> {
        let pattern = request.into_inner();
        match self
            .storage
            .list_keys(&tribbler::storage::Pattern {
                prefix: pattern.prefix,
                suffix: pattern.suffix,
            })
            .await
        {
            Ok(list) => Ok(tonic::Response::new(StringList { list: list.0 })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
    async fn clock(
        &self,
        request: tonic::Request<Clock>,
    ) -> Result<tonic::Response<Clock>, tonic::Status> {
        let at_least = request.into_inner().timestamp;
        match self.storage.clock(at_least).await {
            Ok(timestamp) => Ok(tonic::Response::new(Clock { timestamp })),
            Err(e) => Err(tonic::Status::internal(e.to_string())),
        }
    }
}
