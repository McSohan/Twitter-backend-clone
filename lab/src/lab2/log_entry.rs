use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")] // Optional: makes JSON use lowercase names
pub enum Operation {
    Set,
    Append,
    Remove,
}

#[derive(Serialize, Deserialize, Debug, Clone, Hash)]
pub struct LogEntry {
    pub clock: u64,
    pub value: String,
    pub operation: Operation,
}

impl Ord for LogEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.clock.cmp(&other.clock) {
            Ordering::Equal => self.value.cmp(&other.value),
            ord => ord,
        }
    }
}

impl PartialOrd for LogEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for LogEntry {
    fn eq(&self, other: &Self) -> bool {
        self.clock == other.clock && self.value == other.value
    }
}

impl Eq for LogEntry {}

pub fn deserialize_logs(serialized_logs: &Vec<String>) -> Vec<LogEntry> {
    serialized_logs
        .iter()
        .map(|x| serde_json::from_str(&x).unwrap())
        .collect::<Vec<LogEntry>>()
}

pub fn get_latest_log(logs: &Vec<LogEntry>) -> Option<LogEntry> {
    return logs.iter().max().map(|entry| entry.clone());
}

pub fn get_value_from_logs(logs: &mut Vec<LogEntry>) -> Option<String> {
    let latest_log = get_latest_log(logs);
    match latest_log {
        Some(log) => Some(log.value),
        None => None,
    }
}

pub fn get_list_from_logs(logs: &mut Vec<LogEntry>) -> Vec<String> {
    logs.sort();
    logs.dedup();

    let mut result = Vec::new();
    for log_entry in logs {
        if log_entry.operation == Operation::Append {
            result.push(log_entry.value.clone());
        } else if log_entry.operation == Operation::Remove {
            result.retain(|v| *v != log_entry.value);
        } else {
            panic!("Found Set operation in List Log!! {:?}", log_entry);
        }
    }
    return result;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json;

    #[test]
    fn test_serialization() {
        let log_entry = LogEntry {
            clock: 42,
            value: "test_value".to_string(),
            operation: Operation::Set,
        };

        let serialized = serde_json::to_string(&log_entry).expect("Failed to serialize LogEntry");

        let expected_json = r#"{"clock":42,"value":"test_value","operation":"set"}"#;

        assert_eq!(
            serialized, expected_json,
            "LogEntry did not serialize to expected JSON format"
        );
    }

    #[test]
    fn test_deserialization() {
        let json_str = r#"{"clock":123,"value":"test_deserialized","operation":"append"}"#;

        let deserialized =
            serde_json::from_str::<LogEntry>(json_str).expect("Failed to deserialize LogEntry");

        assert_eq!(
            deserialized.clock, 123,
            "Clock value was not deserialized correctly"
        );
        assert_eq!(
            deserialized.value, "test_deserialized",
            "Value was not deserialized correctly"
        );
        assert_eq!(
            deserialized.operation,
            Operation::Append,
            "Operation was not deserialized correctly"
        );
    }

    #[test]
    fn test_round_trip_serialization() {
        let original = LogEntry {
            clock: 789,
            value: "round_trip_test".to_string(),
            operation: Operation::Remove,
        };

        let json = serde_json::to_string(&original).expect("Failed to serialize LogEntry");

        let deserialized =
            serde_json::from_str::<LogEntry>(&json).expect("Failed to deserialize LogEntry");

        assert_eq!(deserialized.clock, original.clock);
        assert_eq!(deserialized.value, original.value);
        assert_eq!(deserialized.operation, original.operation);

        assert_eq!(
            deserialized, original,
            "Round-tripped LogEntry does not match original"
        );
    }

    #[test]
    fn test_get_latest_log_random_order() {
        let logs = vec![
            LogEntry {
                clock: 25,
                value: "middle".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 10,
                value: "lowest".to_string(),
                operation: Operation::Set,
            },
            LogEntry {
                clock: 50,
                value: "highest".to_string(),
                operation: Operation::Remove,
            },
            LogEntry {
                clock: 35,
                value: "second_highest".to_string(),
                operation: Operation::Set,
            },
        ];

        let latest_log = get_latest_log(&logs);
        assert!(latest_log.is_some(), "Expected Some(LogEntry), got None");

        let latest_log = latest_log.unwrap();
        assert_eq!(latest_log.clock, 50, "Incorrect maximum clock value");
        assert_eq!(
            latest_log.value, "highest",
            "Incorrect value for latest log"
        );
        assert_eq!(
            latest_log.operation,
            Operation::Remove,
            "Incorrect operation for latest log"
        );
    }

    #[test]
    fn test_get_latest_log_empty_list() {
        let logs: Vec<LogEntry> = vec![];

        let latest_log = get_latest_log(&logs);

        assert!(
            latest_log.is_none(),
            "Expected None for empty list, got Some"
        );
    }

    #[test]
    fn test_duplicate_clock_values() {
        let logs = vec![
            LogEntry {
                clock: 200,
                value: "zebra".to_string(),
                operation: Operation::Set,
            },
            LogEntry {
                clock: 200, // Same clock
                value: "apple".to_string(),
                operation: Operation::Set,
            },
            LogEntry {
                clock: 200, // Same clock
                value: "monkey".to_string(),
                operation: Operation::Set,
            },
        ];

        let latest = get_latest_log(&logs);
        assert!(latest.is_some(), "Expected Some(LogEntry), got None");
        let latest = latest.unwrap();

        assert_eq!(
            latest.value, "zebra",
            "Incorrect selection between multiple duplicate clock values"
        );
    }

    #[test]
    #[should_panic]
    fn test_malformed_json() {
        // Invalid JSON (missing colon)
        let invalid_json = r#"{"clock":100,"value":"test","operation" "set"}"#;

        // This should panic
        let _log: LogEntry = serde_json::from_str(invalid_json).unwrap();
    }

    #[test]
    #[should_panic]
    fn test_invalid_operation() {
        // JSON with invalid operation value
        let invalid_operation = r#"{"clock":100,"value":"test","operation":"invalid_op"}"#;

        // This should panic during enum deserialization
        let _log: LogEntry = serde_json::from_str(invalid_operation).unwrap();
    }

    #[test]
    #[ignore] // TODO: do we need to test the performance?
    fn test_performance_large_list() {
        assert_eq!(0, 0)
    }

    #[test]
    fn test_get_value_from_logs_basic() {
        let mut logs = vec![LogEntry {
            clock: 100,
            value: "test_value".to_string(),
            operation: Operation::Set,
        }];

        let result = get_value_from_logs(&mut logs);
        assert_eq!(
            result,
            Some("test_value".to_string()),
            "get_value_from_logs failed with a single log"
        );
    }

    #[test]
    fn test_get_value_from_logs_multiple() {
        let mut logs = vec![
            LogEntry {
                clock: 100,
                value: "first_value".to_string(),
                operation: Operation::Set,
            },
            LogEntry {
                clock: 300,
                value: "latest_value".to_string(),
                operation: Operation::Set,
            },
            LogEntry {
                clock: 200,
                value: "middle_value".to_string(),
                operation: Operation::Set,
            },
        ];

        let result = get_value_from_logs(&mut logs);
        assert_eq!(
            result,
            Some("latest_value".to_string()),
            "get_value_from_logs failed to select highest clock"
        );

        logs.push(LogEntry {
            clock: 300, // Same as existing "latest_value"
            value: "zzz_should_win".to_string(),
            operation: Operation::Set,
        });

        let result = get_value_from_logs(&mut logs);
        assert_eq!(
            result,
            Some("zzz_should_win".to_string()),
            "get_value_from_logs failed with equal clocks"
        );

        logs.push(LogEntry {
            clock: 400, // Same as existing "latest_value"
            value: "zzz_should_win2".to_string(),
            operation: Operation::Set,
        });

        let result = get_value_from_logs(&mut logs);
        assert_eq!(
            result,
            Some("zzz_should_win2".to_string()),
            "get_value_from_logs failed with equal clocks"
        );
    }

    #[test]
    fn test_get_list_from_logs_append() {
        let mut logs = vec![
            LogEntry {
                clock: 100,
                value: "item1".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 200,
                value: "item2".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 300,
                value: "item3".to_string(),
                operation: Operation::Append,
            },
        ];

        let result = get_list_from_logs(&mut logs);
        assert_eq!(
            result,
            vec!["item1", "item2", "item3"],
            "get_list_from_logs failed with Append operations"
        );
    }

    #[test]
    fn test_get_list_from_logs_remove() {
        let mut logs = vec![
            LogEntry {
                clock: 100,
                value: "item1".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 200,
                value: "item2".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 300,
                value: "item1".to_string(), // Remove first item
                operation: Operation::Remove,
            },
        ];

        let result = get_list_from_logs(&mut logs);
        assert_eq!(
            result,
            vec!["item2"],
            "get_list_from_logs failed with Remove operations"
        );

        // Test removing an item that doesn't exist
        logs.push(LogEntry {
            clock: 400,
            value: "nonexistent".to_string(),
            operation: Operation::Remove,
        });

        let result = get_list_from_logs(&mut logs);
        assert_eq!(
            result,
            vec!["item2"],
            "get_list_from_logs incorrectly handled nonexistent item removal"
        );
    }

    #[test]
    fn test_get_list_from_logs_ordering() {
        let mut logs = vec![
            LogEntry {
                clock: 300,
                value: "item3".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 100,
                value: "item1".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 200,
                value: "item2".to_string(),
                operation: Operation::Append,
            },
        ];

        let result = get_list_from_logs(&mut logs);
        assert_eq!(
            result,
            vec!["item1", "item2", "item3"],
            "get_list_from_logs failed to process logs in clock order"
        );
    }

    #[test]
    #[should_panic]
    fn test_get_list_from_logs_rejects_set() {
        // Test that get_list_from_logs rejects Set operations
        let mut logs = vec![
            LogEntry {
                clock: 100,
                value: "item1".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 200,
                value: "set_value".to_string(),
                operation: Operation::Set, // This should cause a panic
            },
        ];

        get_list_from_logs(&mut logs);
    }

    #[test]
    fn test_get_list_from_logs_deduplication() {
        // (1, c), (1, a), (1, b), (2, c), (1, a), (1, b), (1, c)
        let mut logs = vec![
            LogEntry {
                clock: 1,
                value: "c".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 1,
                value: "a".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 1,
                value: "b".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 2,
                value: "c".to_string(),
                operation: Operation::Append,
            },
            LogEntry {
                clock: 1,
                value: "a".to_string(),
                operation: Operation::Append, // Duplicate
            },
            LogEntry {
                clock: 1,
                value: "b".to_string(),
                operation: Operation::Append, // Duplicate
            },
            LogEntry {
                clock: 1,
                value: "c".to_string(),
                operation: Operation::Append, // Duplicate
            },
        ];

        let result = get_list_from_logs(&mut logs);

        // Expected result: [a, b, c, c]
        // a, b, c from clock 1, and another c from clock 2
        assert_eq!(
            result,
            vec!["a", "b", "c", "c"],
            "get_list_from_logs failed to handle deduplication correctly"
        );
    }
}
