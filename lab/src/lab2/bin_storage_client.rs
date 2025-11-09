use super::finder::NetworkFinder;
use super::virtual_bin_wrapper::VirtualBinClientWrapper;
use crate::lab2::common_util::hash_name;
use async_trait::async_trait;
use tribbler::err::TribResult;
use tribbler::storage::{BinStorage, Storage};

// this is the virtual Bin
pub struct BinStorageClient {
    pub physical_bin_addresses: Vec<String>, // this is the list of all physical backends
                                             // pub virtual_bins: HashMap<String, Box<VirtualBinClient>>,
}

// a call to bin() must fetch a "virtual" bin - which is mapped to one of the physical "bins"
// through which commmunication can occur

#[async_trait]
impl BinStorage for BinStorageClient {
    async fn bin(&self, name: &str) -> TribResult<Box<dyn Storage>> {
        // move all the responsibility of communicating with the backend (selecting a backed)
        // to the wrapper (it will handle multiple backends (joining and leaving))
        let virtual_bin_client_wrapper = Box::new(VirtualBinClientWrapper {
            name: name.to_string(),
            back_addrs: self.physical_bin_addresses.clone(),
            name_hash: hash_name(name.to_string()),
            backend_finder: Box::new(NetworkFinder {}),
        });
        return Ok(virtual_bin_client_wrapper);

        // Use the name to select one of the physical bins
        // Create a RPC client for the physical bin
        // Initialize a new virtual bin with the physical bin
        // Store the name and the associated virtual bin in the map for future reference
        // if let Some(virtual_bin_client) = self.virtual_bins.get(name) {
        //     return Ok(virtual_bin_client);
        // }
        // let address_index = hash_name_to_physical_bin_address_idx(
        //     name.to_string(),
        //     self.physical_bin_addresses.len(),
        // );
        // let physical_bin_address = self.physical_bin_addresses[address_index as usize].clone();
        // let physical_bin = StorageClient {
        //     //very important - else we run into transport error (without http)
        //     idx: address_index as usize,
        //     addr: format!("http://{}", physical_bin_address.clone()),
        // };
        // let virtual_bin_client = Box::new(VirtualBinClient {
        //     name: name.to_string(),
        //     physical_bin_client: physical_bin,
        // });
    }
}
