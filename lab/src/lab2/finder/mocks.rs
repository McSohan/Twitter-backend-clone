use std::error::Error;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tribbler::err::TribResult;
use tribbler::storage::{KeyList, KeyString, KeyValue, List, MemStorage, Pattern, Storage};

use super::BackendFinder;

/// Client state that can be controlled for testing
pub struct MockClientState {
    pub is_alive: bool,
    pub is_joining: bool,
    pub fail_after_n_operations: Option<usize>,
    pub total_operations: usize,
}

/// A mockable Storage implementation that wraps a shared storage
pub struct MockClient {
    // Shared storage between all instances
    pub storage: Arc<MemStorage>,

    // Public state that can be directly manipulated in tests
    pub state: Arc<Mutex<MockClientState>>,
}

impl MockClient {
    fn check_operation(&self) -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut state = self.state.lock().unwrap();

        // First check if backend is already dead
        if !state.is_alive {
            return Err("Backend is not alive".into());
        }

        // Increment operation counter
        state.total_operations += 1;
        log::debug!(
            "Backend operation count: {}, fail_after: {:?}",
            state.total_operations,
            state.fail_after_n_operations
        );

        // Check if we should fail after N operations
        if let Some(n) = state.fail_after_n_operations {
            if state.total_operations > n {
                // Changed from >= to > to make it "after n operations"
                state.is_alive = false;
                return Err(format!("Backend failed after {} operations", n).into());
            }
        }

        Ok(())
    }
}

// Implement Storage traits for MockClient by delegating to storage when not failing
#[async_trait]
impl KeyString for MockClient {
    async fn get(&self, key: &str) -> TribResult<Option<String>> {
        self.check_operation()?;
        self.storage.get(key).await
    }

    async fn set(&self, kv: &KeyValue) -> TribResult<bool> {
        self.check_operation()?;
        self.storage.set(kv).await
    }

    async fn keys(&self, p: &Pattern) -> TribResult<List> {
        self.check_operation()?;
        self.storage.keys(p).await
    }
}

#[async_trait]
impl KeyList for MockClient {
    async fn list_get(&self, key: &str) -> TribResult<List> {
        self.check_operation()?;
        self.storage.list_get(key).await
    }

    async fn list_append(&self, kv: &KeyValue) -> TribResult<bool> {
        self.check_operation()?;
        self.storage.list_append(kv).await
    }

    async fn list_remove(&self, kv: &KeyValue) -> TribResult<u32> {
        self.check_operation()?;
        self.storage.list_remove(kv).await
    }

    async fn list_keys(&self, p: &Pattern) -> TribResult<List> {
        self.check_operation()?;
        self.storage.list_keys(p).await
    }
}

#[async_trait]
impl Storage for MockClient {
    async fn clock(&self, at_least: u64) -> TribResult<u64> {
        self.check_operation()?;
        self.storage.clock(at_least).await
    }
}

// Make MockClient clonable
impl Clone for MockClient {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            state: Arc::clone(&self.state),
        }
    }
}

/// A finder that returns mock storage backends with shared storage
pub struct MockBackendFinder {
    // Separate storage for each backend
    pub storages: Vec<Arc<MemStorage>>,
    pub client_states: Vec<Arc<Mutex<MockClientState>>>,
}

impl MockBackendFinder {
    /// Create a new MockBackendFinder with a specified number of backends
    pub fn new(num_backends: usize) -> Self {
        let mut storages = Vec::with_capacity(num_backends);
        let mut client_states = Vec::with_capacity(num_backends);

        for _ in 0..num_backends {
            storages.push(Arc::new(MemStorage::new()));
            client_states.push(Arc::new(Mutex::new(MockClientState {
                is_alive: true,
                is_joining: false,
                fail_after_n_operations: None,
                total_operations: 0,
            })));
        }

        Self {
            storages,
            client_states,
        }
    }
}

#[async_trait]
impl BackendFinder for MockBackendFinder {
    async fn find_alive_backend(
        &self,
        _back_addrs: &Vec<String>,
        start_idx: usize,
        is_joining_allowed: bool,
        forward: bool,
    ) -> Result<(Box<dyn Storage>, usize, bool), Box<dyn Error + Send + Sync>> {
        let n = self.client_states.len();
        if n == 0 {
            return Err("No backends configured".into());
        }

        let start_idx = start_idx % n;
        let indices: Vec<usize> = if forward {
            (0..n).collect()
        } else {
            (0..n).rev().collect()
        };

        for i in 0..n {
            let idx = (indices[i] + start_idx) % n;

            // Check if client is alive and in appropriate state
            let is_alive;
            let is_joining;
            {
                let state = self.client_states[idx].lock().unwrap();
                is_alive = state.is_alive;
                is_joining = state.is_joining;
            }

            if is_alive && (!is_joining || is_joining_allowed) {
                // Create a new client with this backend's storage
                let client = MockClient {
                    storage: Arc::clone(&self.storages[idx]),
                    state: Arc::clone(&self.client_states[idx]),
                };

                return Ok((Box::new(client) as Box<dyn Storage>, idx, !is_joining));
            }
        }

        Err("No alive backend found".into())
    }
}
