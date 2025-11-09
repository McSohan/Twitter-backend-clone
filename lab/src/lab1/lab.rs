use crate::lab1::client::StorageClient;
use crate::lab1::server::StorageServer;
use tonic::transport::Server;
use tribbler::{
    config::BackConfig, err::TribResult, err::TribblerError,
    rpc::trib_storage_server::TribStorageServer, storage::Storage,
};

/// an async function which blocks indefinitely until interrupted serving on
/// the host and port specified in the [BackConfig] parameter.
///
pub async fn serve_back(config: BackConfig) -> TribResult<()> {
    let new_server: TribStorageServer<StorageServer> = TribStorageServer::new(StorageServer {
        storage: config.storage,
    });
    let listener = tokio::net::TcpListener::bind(&config.addr).await;
    // create a listener on the specified socket address
    match listener {
        Ok(socket_listener) => {
            // assuming that successful bind is sufficient to send the ready signal
            if let Some(ready_channel) = config.ready {
                match ready_channel.send(true) {
                    Ok(_) => {}
                    Err(e) => {
                        println!("{e}")
                    }
                };
            }
            let server_builder = Server::builder().add_service(new_server);
            if let Some(mut shutdown_channel) = config.shutdown {
                server_builder
                    .serve_with_incoming_shutdown(
                        tokio_stream::wrappers::TcpListenerStream::new(socket_listener),
                        async move {
                            shutdown_channel.recv().await;
                        },
                    )
                    .await?;
            } else {
                server_builder
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                        socket_listener,
                    ))
                    .await?;
            }
        }
        Err(e) => {
            if let Some(ready_channel) = config.ready {
                match ready_channel.send(false) {
                    Ok(_) => {}
                    Err(e) => {
                        println!("{e}")
                    }
                };
            }
            return Err(Box::new(TribblerError::RpcError(e.to_string())));
        }
    }
    Ok(())
}

/// This function should create a new client which implements the [Storage]
/// trait. It should communicate with the backend that is started in the
/// [serve_back] function.
pub async fn new_client(addr: &str) -> TribResult<Box<dyn Storage>> {
    Ok(Box::new(StorageClient::new(addr))) // Setting this to 0 for now -- will be unused
}
