use std::error::Error;

use crate::lab1::client::StorageClient;

use super::BackendFinder;
use async_trait::async_trait;
use tribbler::storage::{KeyString, Storage};

pub struct NetworkFinder {}

#[async_trait]
impl BackendFinder for NetworkFinder {
    async fn find_alive_backend(
        &self,
        back_addrs: &Vec<String>,
        start_idx: usize,
        is_joining_allowed: bool,
        forward: bool,
    ) -> Result<(Box<dyn Storage>, usize, bool), Box<dyn Error + Send + Sync>> {
        let n = back_addrs.len();
        let start_idx = (start_idx + n) % n;

        let idxes: Vec<usize> = if forward {
            (0..n).collect()
        } else {
            (1..n + 1).rev().collect()
        };

        log::info!("Finding start {} fw {}", start_idx, forward);
        for i in idxes {
            let idx = (i + start_idx) % n;
            log::info!("Checking {}", idx);

            let backend_addr = &back_addrs[idx];

            let test_client = StorageClient {
                addr: format!("http://{}", backend_addr.clone()),
            };

            match test_client.get("READY_KEY").await {
                Ok(ret) => match ret {
                    Some(_) => {
                        return Ok((Box::new(test_client), idx, true));
                    }
                    None => {
                        if is_joining_allowed {
                            return Ok((Box::new(test_client), idx, false));
                        }
                    }
                },
                Err(_) => {} // not alive
            }
        }

        return Err("No live backend found".into());
    }
}
