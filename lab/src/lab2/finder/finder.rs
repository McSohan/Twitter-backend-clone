use std::error::Error;

use async_trait::async_trait;
use tribbler::storage::Storage;

/// Trait that defines functionality for finding and managing alive backend servers
/// in a distributed storage system.
#[async_trait]
pub trait BackendFinder: Send + Sync {
    /// Finds an alive backend server starting from the given index.
    ///
    /// # Arguments
    /// * `start_idx` - The index to start searching from
    /// * `is_joining_allowed` - Whether backends in joining state are allowed
    ///
    /// # Returns
    /// * `Result<(Box<dyn Storage>, usize, bool), Box<dyn Error + Send + Sync>>` - A tuple containing:
    ///   - The found Storage implementation
    ///   - The index of the found backend
    ///   - A boolean indicating if the backend is ready (true) or joining (false)
    async fn find_alive_backend(
        &self,
        back_addrs: &Vec<String>,
        start_idx: usize,
        is_joining_allowed: bool,
        forward: bool,
    ) -> Result<(Box<dyn Storage>, usize, bool), Box<dyn Error + Send + Sync>>;
}
