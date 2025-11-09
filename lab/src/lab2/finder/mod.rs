mod finder;
mod network;

pub use finder::BackendFinder;
pub use network::NetworkFinder;

// #[cfg(test)]
// pub use mocks::{FailingBackendFinder, MockBackendFinder};

#[cfg(test)]
mod mocks;

// Re-export MockBackendFinder for tests
#[cfg(test)]
pub use mocks::MockBackendFinder;
