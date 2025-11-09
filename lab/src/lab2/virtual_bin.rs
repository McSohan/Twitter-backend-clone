/// Wrap the key value server into a distributed key value service.
/*
This is the RPC client from Lab1
*/
use async_trait::async_trait;
use tribbler::colon::{escape, unescape};
use tribbler::err::TribResult;
use tribbler::storage::{KeyList, KeyString, KeyValue, List, Pattern, Storage};

pub struct VirtualBinClient {
    pub name: String,
    pub physical_bin_client: Box<dyn Storage>,
}

// Must implement all the traits that StorageClient implements
// It allows it to be used as a proxy for the physical storage client

// For all the functions
// escape the colon from the name
// escape the colon from the key
// create name::key
// perform RPC using the associated physical bin

#[async_trait]
impl KeyString for VirtualBinClient {
    async fn get(&self, key: &str) -> TribResult<Option<String>> {
        let mut query_key = escape(self.name.as_str()) + "::";
        query_key.push_str(escape(key).as_str());
        let res = self.physical_bin_client.get(query_key.as_str()).await;
        return res;
    }

    async fn set(&self, kv: &KeyValue) -> TribResult<bool> {
        let mut query_key = escape(self.name.as_str()) + "::";
        query_key.push_str(escape(kv.key.clone()).as_str());
        let res = self
            .physical_bin_client
            .set(&KeyValue {
                key: query_key.clone(),
                value: kv.value.clone(),
            })
            .await;
        return res;
    }

    async fn keys(&self, p: &Pattern) -> TribResult<List> {
        // place the name of the bin in the prefix
        // fetch all the keys that match it
        // before returning, remove the name prefix from the keys and unescape the characters
        let mut query_prefix = escape(self.name.as_str()) + "::";
        query_prefix.push_str(escape(p.prefix.clone()).as_str());
        let query_suffix = escape(p.suffix.clone());
        let res = self
            .physical_bin_client
            .keys(&Pattern {
                prefix: query_prefix.clone(),
                suffix: query_suffix.clone(),
            })
            .await;
        match res {
            Ok(key_list) => {
                // This logic is to be improved
                let mut name_removed_list: Vec<String> = Vec::new();
                let escaped_name_colon = escape(self.name.as_str()) + "::";
                let length_of_excess = escaped_name_colon.len();
                for key in key_list.0 {
                    name_removed_list.push(unescape(&key[length_of_excess..]));
                }
                Ok(List(name_removed_list))
            }
            Err(e) => Err(e),
        }
    }
}

#[async_trait]
impl KeyList for VirtualBinClient {
    async fn list_get(&self, key: &str) -> TribResult<List> {
        let mut query_key = escape(self.name.as_str()) + "::";
        query_key.push_str(escape(key).as_str());
        let res = self.physical_bin_client.list_get(query_key.as_str()).await;
        return res;
    }

    async fn list_append(&self, kv: &KeyValue) -> TribResult<bool> {
        let mut query_key = escape(self.name.as_str()) + "::";
        query_key.push_str(escape(kv.key.clone()).as_str());
        let res = self
            .physical_bin_client
            .list_append(&KeyValue {
                key: query_key.clone(),
                value: kv.value.clone(),
            })
            .await;
        return res;
    }

    async fn list_remove(&self, kv: &KeyValue) -> TribResult<u32> {
        let mut query_key = escape(self.name.as_str()) + "::";
        query_key.push_str(escape(kv.key.clone()).as_str());
        let res = self
            .physical_bin_client
            .list_remove(&KeyValue {
                key: query_key.clone(),
                value: kv.value.clone(),
            })
            .await;
        return res;
    }

    async fn list_keys(&self, p: &Pattern) -> TribResult<List> {
        // place the name of the bin in the prefix
        // fetch all the keys that match it
        // before returning, remove the name prefix from the keys and unescape the characters
        let mut query_prefix = escape(self.name.as_str()) + "::";
        query_prefix.push_str(escape(p.prefix.clone()).as_str());
        let query_suffix = escape(p.suffix.clone());
        let res = self
            .physical_bin_client
            .list_keys(&Pattern {
                prefix: query_prefix.clone(),
                suffix: query_suffix.clone(),
            })
            .await;
        match res {
            Ok(key_list) => {
                let mut name_removed_list: Vec<String> = Vec::new();
                let escaped_name_colon = escape(self.name.as_str()) + "::";
                let length_of_excess = escaped_name_colon.len();
                for key in key_list.0 {
                    name_removed_list.push(unescape(&key[length_of_excess..]));
                }
                Ok(List(name_removed_list))
            }
            Err(e) => Err(e),
        }
    }
}

#[async_trait]
impl Storage for VirtualBinClient {
    async fn clock(&self, at_least: u64) -> TribResult<u64> {
        let res = self.physical_bin_client.clock(at_least).await;
        return res;
    }
}

// ToDo: change the keys and list_keys function to just check for the placement of ::
// I was stupid to actually find the lingth of the name + :: since all the :: in the key would be escaped
// Only one :: would remain, finding it will give the position easily
