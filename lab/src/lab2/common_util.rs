// finds the closest backend which is alive - given the index of the backend.
use crate::lab1::client::StorageClient;
use std::collections::hash_map::DefaultHasher;
use std::error::Error;
use std::hash::{Hash, Hasher};
use tribbler::storage::KeyString;

pub fn hash_name(name: String) -> u64 {
    let mut hasher = DefaultHasher::new();
    name.hash(&mut hasher);
    let hash_value = hasher.finish();
    return hash_value;
}

pub fn hash_backend_idx(backend_idx: usize) -> usize {
    return backend_idx;
    // let mut hasher = DefaultHasher::new();
    // backend_idx.hash(&mut hasher);
    // let hash_value = hasher.finish();
    // return hash_value as usize;
}

pub async fn find_alive_backend_helper(
    back_addrs: &Vec<String>,
    mut start_idx: usize,
    is_joining_allowed: bool,
    forward: bool,
) -> Result<(StorageClient, usize, bool), Box<dyn Error>> {
    let n = back_addrs.len();
    start_idx = (start_idx + n) % n;

    let idxes: Vec<usize> = if forward {
        (0..n).collect()
    } else {
        (1..n + 1).rev().collect()
    };

    log::info!("Finding start {} fw {}", start_idx, forward);
    for i in idxes {
        let idx = (i + start_idx) % n;
        // log::info!("Checking {}", idx);

        let backend_addr = &back_addrs[idx];
        let test_client = StorageClient {
            addr: format!("http://{}", backend_addr.clone()),
        };

        match test_client.get("READY_KEY").await {
            Ok(ret) => match ret {
                Some(_) => {
                    log::info!("Found! {}", idx);
                    return Ok((test_client, idx, true));
                }
                None => {
                    if is_joining_allowed {
                        return Ok((test_client, idx, false));
                    }
                }
            },
            Err(_) => {} // not alive
        }
    }
    return Err("No live backend found".into());
}

pub fn find_prev_keeper(v: &Vec<usize>, value: usize) -> usize {
    // Find the largest element smaller than `value`
    let mut candidate = None;

    for &num in v {
        if num < value {
            match candidate {
                Some(current_best) if num > current_best => candidate = Some(num),
                None => candidate = Some(num),
                _ => {}
            }
        }
    }
    // If found, return it
    if candidate.is_some() {
        return candidate.unwrap();
    }
    // Else return the largest element to the right (last element) (v nonempty)
    v.last().copied().unwrap()
}
