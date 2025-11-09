use crate::lab2::finder::BackendFinder;
use std::collections::HashSet;

/// Wrap the key value server into a distributed key value service.
/*
This is the RPC client from Lab1
*/
use crate::lab2::log_entry;
use crate::lab2::log_entry::{
    LogEntry, Operation,
    Operation::{Append, Remove, Set},
};
use crate::lab2::virtual_bin::VirtualBinClient;
use async_trait::async_trait;
use tribbler::err::TribResult;
use tribbler::err::TribblerError;
use tribbler::storage::{KeyList, KeyString, KeyValue, List, Pattern, Storage};

use super::log_entry::{deserialize_logs, get_latest_log};

pub const KEY_STRING_LOG_PREFIX: &str = "KEY_STRING_LOG";
pub const KEY_LIST_LOG_PREFIX: &str = "KEY_LIST_LOG";

pub struct VirtualBinClientWrapper {
    pub name: String,
    pub back_addrs: Vec<String>,
    pub name_hash: u64,
    pub backend_finder: Box<dyn BackendFinder>,
}

impl VirtualBinClientWrapper {
    // Given the index of the backend, find the closest alive/ready backend
    async fn find_alive_backend(
        &self,
        start_idx: usize,
        is_joining_allowed: bool,
    ) -> TribResult<(VirtualBinClient, usize, bool)> {
        let res = self
            .backend_finder
            .find_alive_backend(&self.back_addrs, start_idx, is_joining_allowed, true)
            .await;

        let Ok((tc, ti, ts)) = res else {
            return Err(Box::new(TribblerError::Unknown(
                "No live backend found".to_string(),
            )));
        };

        let client = VirtualBinClient {
            name: self.name.clone(),
            physical_bin_client: tc,
        };

        return Ok((client, ti, ts));
    }

    async fn append_log_retry(&self, kv: &KeyValue, operation: &Operation) -> TribResult<u32> {
        let start_idx: usize = self.name_hash as usize % self.back_addrs.len();
        let query_key = get_query_key(kv.key.as_str(), &operation);

        let (primary, primary_idx, ready) = self.find_alive_backend(start_idx, true).await?;
        let (backup, _, _) = self.find_alive_backend(primary_idx + 1, true).await?;

        let logs = if ready {
            primary.list_get(&query_key).await?
        } else {
            backup.list_get(&query_key).await?
        };

        let count = match operation {
            Remove => {
                let list = get_list_from_log(&logs.0);
                list.iter().filter(|&x| *x == kv.value).count() as u32
            }
            _ => 0,
        };

        let max_log_clock = get_max_log(&logs.0).map(|val| val.clock).unwrap_or(0);
        let new_clock = primary.clock(max_log_clock).await?;
        let new_log = LogEntry {
            clock: new_clock,
            value: kv.value.to_string(),
            operation: operation.clone(),
        };
        let new_log_str = serde_json::to_string(&new_log).unwrap(); // TODO: is this safe?
        let kv = KeyValue {
            key: query_key.to_string(),
            value: new_log_str.clone(),
        };

        // if not ready, we need to append to backup first because primary is still joining
        primary.list_append(&kv).await?;
        backup.list_append(&kv).await?;

        return Ok(count);
    }

    async fn append_log(&self, kv: &KeyValue, operation: Operation) -> TribResult<u32> {
        let start_idx: usize = self.name_hash as usize % self.back_addrs.len();
        let query_key = get_query_key(kv.key.as_str(), &operation);

        let (primary, primary_idx, ready) = self.find_alive_backend(start_idx, true).await?;

        const ERR_MSG: &str = "Primary dies/joins but retry also fails. Replication is TOO SLOW!";
        let handle_retry = |retry_result: TribResult<u32>| -> TribResult<u32> {
            match retry_result {
                Ok(result) => Ok(result),
                Err(_) => {
                    log::error!("{}", ERR_MSG.to_string());
                    Err(Box::new(TribblerError::Unknown(ERR_MSG.to_string())))
                }
            }
        };

        if !ready {
            log::info!("Primary is in joining state, redirecting to backup");
            let retry = self.append_log_retry(&kv, &operation).await;
            return handle_retry(retry);
        }

        let Ok(logs) = primary.list_get(&query_key.as_str()).await else {
            log::info!("Primary failed during list_get");
            let retry = self.append_log_retry(&kv, &operation).await;
            return handle_retry(retry);
        };

        let count = match operation {
            Remove => get_list_from_log(&logs.0)
                .iter()
                .filter(|&x| *x == kv.value)
                .count() as u32,
            _ => 0,
        };

        let max_log_clock = get_max_log(&logs.0).map_or(0, |val| val.clock);
        let Ok(new_clock) = primary.clock(max_log_clock).await else {
            log::info!("Primary failed during clock");
            let retry = self.append_log_retry(&kv, &operation).await;
            return handle_retry(retry);
        };

        let new_log = LogEntry {
            clock: new_clock,
            value: kv.value.clone(),
            operation: operation.clone(),
        };
        let new_log_str = serde_json::to_string(&new_log).unwrap(); // TODO: is this safe?
        let log_kv = KeyValue {
            key: query_key.clone(),
            value: new_log_str.clone(),
        };

        let Ok(_) = primary.list_append(&log_kv).await else {
            log::info!("Primary failed during list_append");
            let retry = self.append_log_retry(&kv, &operation).await;
            return handle_retry(retry);
        };

        // everything is fine so far, backup can still fail
        let (backup, _, _) = self.find_alive_backend(primary_idx + 1, true).await?;

        // if backup appends successfully return
        if let Ok(_) = backup.list_append(&log_kv).await {
            return Ok(count);
        }

        // otherwise retry
        log::info!("Backup failed during list_append, trying another backup");
        let (backup, _, _) = self.find_alive_backend(primary_idx + 1, true).await?;
        backup.list_append(&log_kv).await?;

        VirtualBinClientWrapper::garbage_collect(primary, backup, &kv.key, logs.0, &operation)
            .await;

        return Ok(count);
    }

    async fn garbage_collect(
        primary: VirtualBinClient,
        backup: VirtualBinClient,
        key: &String,
        logs: Vec<String>,
        operation: &Operation,
    ) {
        match operation {
            Set => {
                VirtualBinClientWrapper::garbage_collect_keystring(primary, backup, key, logs).await
            }
            Append | Remove => {
                VirtualBinClientWrapper::garbage_collect_keylist(primary, backup, key, logs).await
            }
        };
    }

    async fn garbage_collect_keylist(
        primary: VirtualBinClient,
        backup: VirtualBinClient,
        key: &String,
        logs: Vec<String>,
    ) {
        let mut entries = deserialize_logs(&logs);
        entries.sort();
        entries.dedup();

        let mut to_retain: HashSet<LogEntry> = HashSet::new();
        for log_entry in entries.iter() {
            if log_entry.operation == Operation::Append {
                to_retain.insert(log_entry.clone());
            } else if log_entry.operation == Operation::Remove {
                to_retain.retain(|v| *v.value != log_entry.value);
            } else {
                panic!("Found Set operation in List Log!! {:?}", log_entry);
            }
        }
        let serialized_retain: Vec<String> = to_retain
            .iter()
            .map(|l| serde_json::to_string(l).unwrap())
            .collect();

        for l in logs.iter().filter(|l| !serialized_retain.contains(*l)) {
            let kv = KeyValue {
                key: key.clone(),
                value: l.clone(),
            };
            let (r1, r2) = tokio::join!(primary.list_remove(&kv), backup.list_remove(&kv));
            if r1.is_err() || r2.is_err() {
                return; // Someone died, just abort GC.
            }
        }
    }

    async fn garbage_collect_keystring(
        primary: VirtualBinClient,
        backup: VirtualBinClient,
        key: &String,
        logs: Vec<String>,
    ) {
        let entries: Vec<LogEntry> = logs
            .iter()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let latest = get_latest_log(&entries);
        if let Some(keep_entry) = latest {
            let latest_str = serde_json::to_string(&keep_entry).unwrap();
            for item in logs.into_iter().filter(|l| *l != latest_str) {
                let kv = KeyValue {
                    key: key.clone(),
                    value: item.clone(),
                };
                let (r1, r2) = tokio::join!(primary.list_remove(&kv), backup.list_remove(&kv));
                if r1.is_err() || r2.is_err() {
                    return; // Someone died, just abort GC.
                }
            }
        } else {
            return;
        }
    }
}

#[async_trait]
impl KeyString for VirtualBinClientWrapper {
    async fn get(&self, key: &str) -> TribResult<Option<String>> {
        let start_idx = self.name_hash as usize % self.back_addrs.len();
        // the first iteration is for primary, which might die during operation
        // we loop again for the backup (which is guaranteed to not die)
        for _ in 0..2 {
            let (server, _, _) = self.find_alive_backend(start_idx, false).await?;
            let query_key = [KEY_STRING_LOG_PREFIX, key].join("::");

            let Ok(logs) = server.list_get(&query_key.as_str()).await else {
                log::info!("Something went wrong in get");
                continue;
            };

            let Some(log) = get_max_log(&logs.0) else {
                log::info!("No log found for key: {}", key);
                return Ok(None);
            };

            if log.value.is_empty() {
                return Ok(None);
            }

            return Ok(Some(log.value));
        }

        // This shoud never happen
        log::error!("Two backends die in two iterations");
        return Err(Box::new(TribblerError::Unknown(
            "No live backend found".to_string(),
        )));
    }

    async fn set(&self, kv: &KeyValue) -> TribResult<bool> {
        self.append_log(kv, Operation::Set).await?;
        Ok(true)
    }

    async fn keys(&self, p: &Pattern) -> TribResult<List> {
        let start_idx = self.name_hash as usize % self.back_addrs.len();
        let query_pattern_prefix = [KEY_STRING_LOG_PREFIX, p.prefix.as_str()].join("::");
        let query_pattern = Pattern {
            prefix: query_pattern_prefix.clone(),
            suffix: p.suffix.clone(),
        };

        // try 2 times - 1st time, we tolerate an error (primary can die)
        // the second time goes to the backup - which shouldnt die
        for _ in 0..2 {
            let (server, _, _) = self.find_alive_backend(start_idx, false).await?;

            let mut server_disconnected = false;

            // ignore the error while reattempting
            let Ok(keys) = server.list_keys(&query_pattern).await else {
                continue;
            };

            let mut valid_keys = Vec::<String>::new();
            for key in keys.0 {
                let Ok(logs) = server.list_get(&key).await else {
                    log::info!("Server disconnected when reading list_get");
                    server_disconnected = true;
                    break;
                };

                let Some(max_log) = get_max_log(&logs.0) else {
                    continue;
                };

                if max_log.value.is_empty() {
                    continue;
                }

                let stripped_key = key.strip_prefix(query_pattern_prefix.as_str()).unwrap();
                valid_keys.push(stripped_key.to_string());
            }

            if server_disconnected {
                continue;
            }

            return Ok(List(valid_keys));
        }

        log::error!("Two backends die in two iterations. Keys loop too slow.");
        return Err(Box::new(TribblerError::Unknown(
            "No live backend found".to_string(),
        )));
    }
}

#[async_trait]
impl KeyList for VirtualBinClientWrapper {
    async fn list_get(&self, key: &str) -> TribResult<List> {
        log::info!("List Get {} K{}", self.name, key);
        let start_idx = self.name_hash as usize % self.back_addrs.len();

        for _ in 0..2 {
            let (server, _, _) = self.find_alive_backend(start_idx, false).await?;
            log::info!("Got server {}", server.name);
            let query_key = [KEY_LIST_LOG_PREFIX, key].join("::");

            let Ok(logs) = server.list_get(&query_key.as_str()).await else {
                log::info!("Something went wrong in list_get");
                continue;
            };

            return Ok(List(get_list_from_log(&logs.0)));
        }

        log::error!("Two backends die in two iterations");
        return Err(Box::new(TribblerError::Unknown(
            "No live backend found".to_string(),
        )));
    }

    async fn list_append(&self, kv: &KeyValue) -> TribResult<bool> {
        log::info!("List Append {} {:?}", self.name, kv);
        self.append_log(kv, Operation::Append).await?;
        Ok(true)
    }

    async fn list_remove(&self, kv: &KeyValue) -> TribResult<u32> {
        log::info!("List Remove {} {:?}", self.name, kv);
        self.append_log(kv, Operation::Remove).await
    }

    async fn list_keys(&self, p: &Pattern) -> TribResult<List> {
        let start_idx = self.name_hash as usize % self.back_addrs.len();
        let query_pattern_prefix = [KEY_LIST_LOG_PREFIX, p.prefix.as_str()].join("::");
        let query_pattern = Pattern {
            prefix: query_pattern_prefix.clone(),
            suffix: p.suffix.clone(),
        };

        // try 2 times - 1st time, we tolerate an error (primary can die)
        // the second time goes to the backup - which shouldnt die
        for _ in 0..2 {
            let (server, _, _) = self.find_alive_backend(start_idx, false).await?;

            let mut server_disconnected = false;

            // ignore the error while reattempting
            let Ok(keys) = server.list_keys(&query_pattern).await else {
                continue;
            };

            let mut valid_keys = Vec::<String>::new();
            for key in keys.0 {
                let Ok(logs) = server.list_get(&key).await else {
                    log::info!("Server disconnected when reading list_get");
                    server_disconnected = true;
                    break;
                };

                let list = get_list_from_log(&logs.0);
                if list.is_empty() {
                    continue;
                }

                let stripped_key = key.strip_prefix(query_pattern_prefix.as_str()).unwrap();
                valid_keys.push(stripped_key.to_string());
            }

            if server_disconnected {
                continue;
            }

            return Ok(List(valid_keys));
        }

        log::error!("Two backends die in two iterations");
        return Err(Box::new(TribblerError::Unknown(
            "No live backend found".to_string(),
        )));
    }
}

#[async_trait]
impl Storage for VirtualBinClientWrapper {
    async fn clock(&self, at_least: u64) -> TribResult<u64> {
        let start_idx = self.name_hash as usize % self.back_addrs.len();
        let (primary, primary_idx, ready) = self.find_alive_backend(start_idx, true).await?;

        // if primary is joining, we can just sprint now
        if !ready {
            let (backup, _, _) = self.find_alive_backend(primary_idx + 1, true).await?;
            let max_clock = backup.clock(at_least).await?;
            return Ok(primary.clock(max_clock).await?);
        }

        // if primary just died, sprint to clock the new primary/backup
        let Ok(max_clock) = primary.clock(at_least).await else {
            let (primary, primary_idx, _) = self.find_alive_backend(primary_idx, true).await?;
            let (backup, _, _) = self.find_alive_backend(primary_idx + 1, true).await?;

            let max_clock = primary.clock(at_least).await?;
            return Ok(backup.clock(max_clock).await?);
        };

        // primary goes through perfectly, backup clock can die now
        let (backup, backup_idx, _) = self.find_alive_backend(primary_idx + 1, true).await?;

        // if backup also clocks well, we just return
        if let Ok(final_clock) = backup.clock(max_clock).await {
            // No one died, or Joining after Primary.
            return Ok(final_clock);
        };
        let (backup, _, _) = self.find_alive_backend(backup_idx + 1, true).await?;

        // if backup fails, we can just retry once
        return backup.clock(max_clock).await;
    }
}

fn get_max_log(serialized_logs: &Vec<String>) -> Option<LogEntry> {
    log_entry::get_latest_log(&log_entry::deserialize_logs(serialized_logs))
}

fn get_list_from_log(serialized_logs: &Vec<String>) -> Vec<String> {
    let mut logs = log_entry::deserialize_logs(serialized_logs);
    log_entry::get_list_from_logs(&mut logs)
}

fn get_query_key(key: &str, operation: &Operation) -> String {
    match operation {
        Set => [KEY_STRING_LOG_PREFIX, key].join("::"),
        Append => [KEY_LIST_LOG_PREFIX, key].join("::"),
        Remove => [KEY_LIST_LOG_PREFIX, key].join("::"),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::map::Keys;

    use crate::lab2::finder::MockBackendFinder;

    use super::*;

    #[tokio::test]
    async fn test_primary_fails_during_get() {
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();

        // Setup test environment with mutable finder
        let primary_idx = 0;
        let finder = MockBackendFinder::new(3);

        // Store a reference to client_states before moving finder into the box
        let client_states = &finder.client_states.clone();

        // Create the wrapper with our mock finder
        let wrapper = VirtualBinClientWrapper {
            name: "test_bin".to_string(),
            back_addrs: vec![
                "backend1".to_string(),
                "backend2".to_string(),
                "backend3".to_string(),
            ],
            name_hash: primary_idx, // Ensure we always start with backend 0 as primary
            backend_finder: Box::new(finder),
        };

        // Set up test data using the wrapper itself
        let set_result = wrapper.set(&KeyValue::new("test_key", "test_value")).await;
        assert!(set_result.is_ok(), "Initial set should succeed");

        // First get call to verify data was properly set
        let result = wrapper.get("test_key").await;
        assert!(result.is_ok(), "Initial get should succeed");
        assert_eq!(
            result.unwrap(),
            Some("test_value".to_string()),
            "Should return the value we set"
        );

        // Configure primary to fail on first operation (but still be discoverable)
        {
            let mut state = client_states[primary_idx as usize].lock().unwrap();
            state.fail_after_n_operations = Some(0); // Fail immediately on first operation

            // Keep is_alive as true so it's still discoverable
            state.is_alive = true;
        }

        log::info!("Primary configured to fail on next operation");

        // Get should now succeed by using backup after primary fails
        let result = wrapper.get("test_key").await;

        // Verify the operation succeeded despite primary failure
        assert!(result.is_ok(), "Get should succeed using backup");
        assert_eq!(
            result.unwrap(),
            Some("test_value".to_string()),
            "Should return correct value from backup"
        );
    }

    #[tokio::test]
    async fn test_primary_fails_during_list_get() {
        // Initialize logger for this test
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();

        // Setup test environment
        let primary_idx = 0;
        let finder = MockBackendFinder::new(3);
        let client_states = &finder.client_states.clone();

        // Create the wrapper with our mock finder
        let wrapper = VirtualBinClientWrapper {
            name: "test_bin".to_string(),
            back_addrs: vec![
                "backend1".to_string(),
                "backend2".to_string(),
                "backend3".to_string(),
            ],
            name_hash: primary_idx, // Ensure we always start with backend 0 as primary
            backend_finder: Box::new(finder),
        };

        // Set up test data using list_append
        log::info!("Setting up initial list data");
        let append_result = wrapper
            .list_append(&KeyValue::new("test_list", "item1"))
            .await;
        assert!(append_result.is_ok(), "Initial list_append should succeed");

        let append_result = wrapper
            .list_append(&KeyValue::new("test_list", "item2"))
            .await;
        assert!(append_result.is_ok(), "Second list_append should succeed");

        // Verify initial list content
        log::info!("Verifying initial list content");
        let result = wrapper.list_get("test_list").await;
        assert!(result.is_ok(), "Initial list_get should succeed");
        let list = result.unwrap().0;
        assert_eq!(list.len(), 2, "List should have 2 items");
        assert!(
            list.contains(&"item1".to_string()),
            "List should contain item1"
        );
        assert!(
            list.contains(&"item2".to_string()),
            "List should contain item2"
        );

        // Configure primary to fail on next operation
        {
            let mut state = client_states[primary_idx as usize].lock().unwrap();
            state.fail_after_n_operations = Some(0); // Fail immediately on next operation
            state.is_alive = true; // Keep is_alive as true so it's still discoverable
        }
        log::info!("Primary configured to fail on next operation");

        // Call list_get - primary should fail, backup should succeed
        log::info!("Calling list_get after primary configured to fail");
        let result = wrapper.list_get("test_list").await;

        // Verify the operation succeeded despite primary failure
        assert!(result.is_ok(), "list_get should succeed using backup");
        let list = result.unwrap().0;
        assert_eq!(list.len(), 2, "List should still have 2 items");
        assert!(
            list.contains(&"item1".to_string()),
            "List should still contain item1"
        );
        assert!(
            list.contains(&"item2".to_string()),
            "List should still contain item2"
        );

        // Additional list operation to verify system continues to work
        log::info!("Append another item to verify system continues to work");
        let append_result = wrapper
            .list_append(&KeyValue::new("test_list", "item3"))
            .await;
        assert!(
            append_result.is_ok(),
            "list_append after failure should succeed"
        );

        // Final verification that all operations worked correctly
        log::info!("Final verification");
        let result = wrapper.list_get("test_list").await;
        assert!(result.is_ok(), "Final list_get should succeed");
        let list = result.unwrap().0;
        assert_eq!(list.len(), 3, "List should now have 3 items");
        assert!(
            list.contains(&"item1".to_string()),
            "List should contain item1"
        );
        assert!(
            list.contains(&"item2".to_string()),
            "List should contain item2"
        );
        assert!(
            list.contains(&"item3".to_string()),
            "List should contain item3"
        );

        log::info!("Test completed successfully");
    }

    #[tokio::test]
    async fn test_primary_failure_after_n_operations() {
        // Initialize logger with debug level to see more details
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();

        // Test with different failure thresholds
        for i in 0..3 {
            log::info!("==== Testing with failure after {} operations ====", i);

            // Create clean test environment for each iteration
            let primary_idx = 0;
            let finder = MockBackendFinder::new(3);
            let client_states = finder.client_states.clone(); // Remove & to avoid borrowing issues

            // Reset operation counts and ensure all backends start as alive
            for j in 0..3 {
                let mut state = client_states[j].lock().unwrap();
                state.total_operations = 0;
                state.is_alive = true;
                state.is_joining = false;
                state.fail_after_n_operations = None;
            }

            // Create the wrapper with our mock finder
            let wrapper = VirtualBinClientWrapper {
                name: format!("test_bin_{}", i), // Use unique bin name for each iteration
                back_addrs: vec![
                    "backend1".to_string(),
                    "backend2".to_string(),
                    "backend3".to_string(),
                ],
                name_hash: primary_idx as u64,
                backend_finder: Box::new(finder),
            };

            // Step 1: Initial set operation
            log::info!("Step 1: Initial set operation");
            let set_result = wrapper
                .set(&KeyValue::new(&format!("test_key_{}", i), "initial_value"))
                .await;
            assert!(set_result.is_ok(), "Initial set should succeed");

            // Log operation counts after initial set
            for j in 0..3 {
                let state = client_states[j].lock().unwrap();
                log::debug!(
                    "After initial set - Backend {}: alive={}, operations={}",
                    j,
                    state.is_alive,
                    state.total_operations
                );
            }

            // Step 2: Initial get to verify
            log::info!("Step 2: Initial get to verify");
            let result = wrapper.get(&format!("test_key_{}", i)).await;
            assert!(result.is_ok(), "Initial get should succeed");
            assert_eq!(
                result.unwrap(),
                Some("initial_value".to_string()),
                "Should return the initial value we set"
            );

            // Log operation counts after initial get
            for j in 0..3 {
                let state = client_states[j].lock().unwrap();
                log::debug!(
                    "After initial get - Backend {}: alive={}, operations={}",
                    j,
                    state.is_alive,
                    state.total_operations
                );
            }

            // Configure primary to fail after i operations
            {
                let mut state = client_states[primary_idx].lock().unwrap();

                // Reset operation counter before setting fail threshold
                state.total_operations = 0;

                state.fail_after_n_operations = Some(i);
                state.is_alive = true;
            }
            log::info!("Primary configured to fail after {} operations", i);

            // Step 3: Second set operation
            log::info!("Step 3: Second set operation");
            let set_result = wrapper
                .set(&KeyValue::new(&format!("test_key_{}", i), "updated_value"))
                .await;
            assert!(
                set_result.is_ok(),
                "Set should succeed (may use backup if primary failed)"
            );

            // Log operation counts after second set
            for j in 0..3 {
                let state = client_states[j].lock().unwrap();
                log::debug!(
                    "After second set - Backend {}: alive={}, operations={}",
                    j,
                    state.is_alive,
                    state.total_operations
                );
            }

            // Step 4: Second get to verify
            log::info!("Step 4: Second get to verify");
            let result = wrapper.get(&format!("test_key_{}", i)).await;
            assert!(result.is_ok(), "Get should succeed");
            assert_eq!(
                result.unwrap(),
                Some("updated_value".to_string()),
                "Should return the updated value"
            );

            // Log backend states to verify failure behavior
            for j in 0..3 {
                let state = client_states[j].lock().unwrap();
                log::info!(
                    "Backend {}: alive={}, operations={}",
                    j,
                    state.is_alive,
                    state.total_operations
                );
            }
        }

        log::info!("All tests completed successfully");
    }

    #[tokio::test]
    async fn test_writing_to_joining_backend() {
        // Initialize logger
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();

        // Setup test environment
        let primary_idx = 0;
        let test_key = "joining_test_key";
        let test_value = "test_value";
        let test_key2 = "after_ready_key";
        let test_value2 = "after_ready_value";

        // Create finder with separate storage for each backend
        let finder = MockBackendFinder::new(3);
        let storages = finder.storages.clone();
        let client_states = finder.client_states.clone();

        // Set backend 0 (primary) to joining state
        {
            let mut state = client_states[primary_idx].lock().unwrap();
            state.is_joining = true;
            state.is_alive = true;
        }
        log::info!("Primary backend set to joining state");

        // Create the wrapper with our mock finder
        let wrapper = VirtualBinClientWrapper {
            name: "test_bin".to_string(),
            back_addrs: vec![
                "backend1".to_string(),
                "backend2".to_string(),
                "backend3".to_string(),
            ],
            name_hash: primary_idx as u64, // Ensure backend 0 is primary
            backend_finder: Box::new(finder),
        };

        // Step 2: Write data while primary is joining
        log::info!("Setting value with joining primary");
        let set_result = wrapper.set(&KeyValue::new(test_key, test_value)).await;
        assert!(set_result.is_ok(), "Set operation should succeed");

        let get_result = wrapper.get(test_key).await;
        assert!(get_result.is_ok(), "Set operation should succeed");
        assert_eq!(get_result.unwrap(), Some(test_value.to_string()));

        // Log backend states to see which were used
        for i in 0..3 {
            let state = client_states[i].lock().unwrap();
            log::info!(
                "After initial set - Backend {}: alive={}, joining={}, operations={}",
                i,
                state.is_alive,
                state.is_joining,
                state.total_operations
            );
        }

        // Step 3: Transition primary to ready state
        {
            let mut state = client_states[primary_idx].lock().unwrap();
            state.is_joining = false;
        }
        log::info!("Primary backend transitioned to ready state");

        // Step 4: Read data directly from primary
        log::info!("Getting value after primary is ready");
        let result = wrapper.get(test_key).await;
        assert!(result.is_ok(), "Get operation should succeed");
        assert_eq!(
            result.unwrap(),
            Some(test_value.to_string()),
            "Should return the value we set while primary was joining"
        );

        // Log backend states to see which were used for get
        for i in 0..3 {
            let state = client_states[i].lock().unwrap();
            log::info!(
                "After get - Backend {}: alive={}, joining={}, operations={}",
                i,
                state.is_alive,
                state.is_joining,
                state.total_operations
            );
        }

        // Step 5: Additional verification with new data
        log::info!("Setting and getting additional data with ready primary");
        let set_result = wrapper.set(&KeyValue::new(test_key2, test_value2)).await;
        assert!(set_result.is_ok(), "Second set operation should succeed");

        let result = wrapper.get(test_key2).await;
        assert!(result.is_ok(), "Second get operation should succeed");
        assert_eq!(
            result.unwrap(),
            Some(test_value2.to_string()),
            "Should return the second value we set after primary became ready"
        );

        // Final log of backend states
        for i in 0..3 {
            let state = client_states[i].lock().unwrap();
            log::info!(
                "Final state - Backend {}: alive={}, joining={}, operations={}",
                i,
                state.is_alive,
                state.is_joining,
                state.total_operations
            );
        }

        let mut i = 0 as usize;
        for storage in storages {
            if let Ok(keys) = storage
                .list_keys(&Pattern {
                    prefix: "".to_string(),
                    suffix: "".to_string(),
                })
                .await
            {
                for key in keys.0 {
                    log::info!("storage #{} {:?}", i, storage.list_get(&key).await);
                }
            }

            i += 1;
        }

        log::info!("Test completed successfully");
    }
}
