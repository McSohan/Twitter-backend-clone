use crate::lab1::client::StorageClient;
use crate::lab2::common_util;
use core::fmt;
use std::collections::HashSet;
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::{future, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{channel, Receiver};
use tokio::sync::RwLock;
use tokio::{select, task::JoinSet, time::sleep};
use tribbler::colon::unescape;
use tribbler::storage::{KeyList, KeyString, KeyValue, Pattern, Storage};
use tribbler::{config::KeeperConfig, err::TribResult};

use super::common_util::hash_backend_idx;

const SYNC_INTERVAL: Duration = Duration::from_millis(100);
const KEEPER_CHECK_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct Keeper {
    /// The addresses of the backends
    backs: Vec<String>,
    num_backs: usize,
    /// The addresses of keepers
    addrs: Vec<String>,
    /// The index of this keeper
    idx: usize,
    /// Send a value when the keeper is ready. The distributed key-value
    /// service should be ready to serve when *any* of the keepers is
    /// ready.
    my_backs: Arc<RwLock<Vec<BackendInfo>>>,
}

impl Keeper {
    pub async fn run(kc: KeeperConfig) -> TribResult<Keeper> {
        let my_backs = kc
            .backs
            .iter()
            .enumerate()
            .map(|(idx, addr)| BackendInfo {
                idx,
                addr: addr.clone(),
                state: BackendState::Unknown, // Start with all DontCare?
            })
            .collect();
        // log::info!("MYBACKS {:?}", my_backs);
        let instance = Keeper {
            num_backs: kc.backs.len(),
            backs: kc.backs,
            addrs: kc.addrs,
            idx: kc.this,
            my_backs: Arc::new(RwLock::new(my_backs)),
        };
        Keeper::ready(kc.ready).await?;

        instance.bootstrap().await;
        // Clone Arcs
        let back_checker = instance.clone();
        let keep_checker = instance.clone();
        let keep_listener = instance.clone();

        let (back_event_tx, back_event_rx) = channel(1);

        log::info!("Spawning Keeper {}", instance.idx);
        select! {
            _ = instance.run_sync(back_event_tx) => {},
            _ = back_checker.backend_event_handler(back_event_rx) => {},
            _ = keep_checker.run_keeper_check() => {},
            _ = keep_listener.ping_listener() => {},
            _ = Keeper::shutdown_signal(kc.shutdown) => {}
        }

        Ok(instance)
    }

    async fn run_sync(&self, back_event_tx: tokio::sync::mpsc::Sender<BackendInfo>) {
        let mut current_clock = 0;
        let mut first_time = true;
        loop {
            let mut set: JoinSet<Option<SyncResult>> = JoinSet::new();

            let current_backs = self.my_backs.read().await;
            log::debug!("K{} Running sync", self.idx);
            for info in current_backs
                .iter()
                .filter(|i| i.state != BackendState::DontCare)
            {
                let addr = info.addr.clone();
                let idx = info.idx;
                set.spawn(async move {
                    let client = StorageClient::new(&format!("http://{}", addr));
                    match client.clock(current_clock).await {
                        Ok(clock) => Some(SyncResult {
                            info: BackendInfo {
                                idx,
                                addr,
                                state: BackendState::Alive,
                            },
                            clock,
                        }),
                        Err(_) => Some(SyncResult {
                            info: BackendInfo {
                                idx,
                                addr,
                                state: BackendState::Dead,
                            },
                            clock: 0,
                        }),
                    }
                });
            }
            drop(current_backs);

            if !first_time {
                set.spawn(async {
                    sleep(SYNC_INTERVAL).await;
                    None
                });
            } else {
                first_time = false;
            }

            let mut new_infos = vec![];
            while let Some(join_clock) = set.join_next().await {
                let sync_result = join_clock.unwrap_or(None); // If there was a Join Error, the task is over, we can basically ignore it.
                match sync_result {
                    Some(result) => {
                        if result.clock > current_clock {
                            current_clock = result.clock;
                        }
                        new_infos.push(result.info);
                    }
                    None => continue,
                };
            }

            log::debug!("K{} sync results received", self.idx);
            let infos = self.my_backs.read().await;
            print!("K{} BACKS  ", self.idx);
            // DEAD CODE - ONLY USED FOR PRINTING
            // let care_states = infos
            //     .iter()
            //     .filter(|f| f.state != BackendState::DontCare)
            //     .map(|f| (f.idx, f.state))
            //     .collect::<Vec<(usize, BackendState)>>();
            // for (i, s) in &care_states {
            //     print!("{}:{} ", i, s);
            // }
            // println!();
            // log::info!("K{} mybacks {:?}", self.idx, care_states);
            let mut state_changed = false;
            for new_info in &new_infos {
                let new_state = &new_info.state;
                let idx = new_info.idx;
                let previous_state = &(*infos)[idx].state;
                if previous_state != new_state {
                    log::info!(
                        "K{} State Change Detected {} {}->{}",
                        self.idx,
                        idx,
                        previous_state,
                        new_state
                    );
                    state_changed = true;
                    break;
                }
            }
            // If nothing changed
            drop(infos);
            if !state_changed {
                continue;
            }

            let mut infos = self.my_backs.write().await;

            for new_info in new_infos {
                let new_state = new_info.state;
                let idx = new_info.idx;
                let previous_state = (*infos)[idx].state;
                match previous_state {
                    BackendState::DontCare => continue,
                    BackendState::Unknown => {
                        (*infos)[idx].state = new_state;
                        continue;
                    }
                    BackendState::Alive | BackendState::Dead => {
                        if new_state != previous_state {
                            (*infos)[idx].state = new_state;
                            let info = (*infos)[idx].clone();
                            drop(infos);
                            log::info!("K{} sending new state {:?}", self.idx, info);
                            back_event_tx.send(info).await.unwrap();
                            break; // There can only be one backend event.
                        }
                    }
                }
            }
        }
    }

    async fn backend_event_handler(&self, mut back_event_rx: Receiver<BackendInfo>) {
        while let Some(info) = back_event_rx.recv().await {
            log::warn!("Handling Backend Event!! {:?}", info);
            match info.state {
                BackendState::Alive => {
                    // This node was dead, and is now alive.
                    self.handle_new_node(info.idx, &info.addr).await;
                }
                BackendState::Dead => {
                    self.handle_death(info.idx).await;
                }
                _ => {
                    panic!("Received invalid state in Backend Event Handler {:?}", info);
                }
            }
        }
    }

    async fn run_keeper_check(&self) {
        let mut alive_count = 1;
        loop {
            // Ping keepers
            // Update my_addrs as necessary
            //      for new addrs this Keeper is responsible for, set to BackendState::Unknown
            //      for addrs this Keeper is no longer responsible for, set to BackendState::DontCare
            let mut alive_keepers = self.get_alive_keepers().await;
            let new_alive = alive_keepers.len();

            if new_alive != alive_count {
                alive_count = new_alive;
                alive_keepers.sort();
                let mut prev_prev_keeper_idx = self.idx.clone();
                for _ in 0..2 {
                    prev_prev_keeper_idx =
                        common_util::find_prev_keeper(&alive_keepers, prev_prev_keeper_idx.clone());
                }
                // acquire write lock
                let mut infos = self.my_backs.write().await;
                for v in infos.iter_mut() {
                    let query_idx = hash_backend_idx(v.idx) % self.addrs.len();
                    //check if we are responsible for query_idx (each backend)
                    if prev_prev_keeper_idx < self.idx {
                        if query_idx <= self.idx
                            && query_idx > prev_prev_keeper_idx
                            && v.state == BackendState::DontCare
                        {
                            v.state = BackendState::Unknown;
                        } else if !(query_idx <= self.idx && query_idx > prev_prev_keeper_idx) {
                            v.state = BackendState::DontCare;
                        }
                    } else {
                        // >=
                        if (query_idx <= self.idx || query_idx > prev_prev_keeper_idx)
                            && v.state == BackendState::DontCare
                        {
                            v.state = BackendState::Unknown;
                        } else if query_idx > self.idx && query_idx <= prev_prev_keeper_idx {
                            v.state = BackendState::DontCare;
                        }
                    }
                }
                drop(infos);
            }

            sleep(KEEPER_CHECK_INTERVAL).await;
        }
    }

    // async fn bootstrap(&self) {
    //     let alive_keeps = self.get_alive_keepers().await;
    //     if alive_keeps.len() == 1 {
    //         log::warn!("BOOTSTRAPPING!");

    //         for (idx, back) in self.backs.iter().enumerate() {
    //             let addr = back.clone();
    //             let client = StorageClient::new(&format!("http://{}", addr));
    //             let result = client
    //                 .set(&KeyValue {
    //                     key: String::from("READY_KEY"),
    //                     value: String::from("READY"),
    //                 })
    //                 .await;
    //             // Don't care about result, just setting everyone as Ready if they are alive!
    //             match result {
    //                 Ok(_) => {
    //                     log::info!("{} bootstrapped", idx)
    //                 }
    //                 _ => {}
    //             }
    //         }
    //     }
    // }

    // Parallel Bootstrap
    async fn bootstrap(&self) {
        let alive_keeps = self.get_alive_keepers().await;
        if alive_keeps.len() == 1 {
            log::warn!("BOOTSTRAPPING!");

            let mut set: JoinSet<()> = JoinSet::new();
            for (idx, back) in self.backs.iter().enumerate() {
                let addr = back.clone();
                set.spawn(async move {
                    let client = StorageClient::new(&format!("http://{}", addr));
                    let result = client
                        .set(&KeyValue {
                            key: String::from("READY_KEY"),
                            value: String::from("READY"),
                        })
                        .await;
                    // Don't care about result, just setting everyone as Ready if they are alive!
                    match result {
                        Ok(_) => {
                            log::info!("{} bootstrapped", idx)
                        }
                        _ => {}
                    }
                });
            }
            while let Some(_) = set.join_next().await {}
        }
    }

    async fn get_alive_keepers(&self) -> Vec<usize> {
        // Returns vec of indices of alive keepers, including self.
        // let mut set: JoinSet<Option<KeeperCheckResult>> = JoinSet::new();
        let mut results = vec![];

        for (idx, keep) in self.addrs.iter().enumerate() {
            if keep == &self.addrs[self.idx] {
                continue;
            }
            let keep_addr_clone = keep.clone();
            results.push(match TcpStream::connect(keep_addr_clone).await {
                Ok(_) => Some(KeeperCheckResult { idx, alive: true }),
                Err(_) => Some(KeeperCheckResult { idx, alive: false }),
            });
            // Instantly drop the connection. Just checking if we can connect
        }

        let mut alive_keepers: Vec<usize> = Vec::new();
        alive_keepers.push(self.idx);
        // while let Some(join_clock) = set.join_next().await {
        //     let result = join_clock.unwrap_or(None); // If there was a Join Error, the task is over, we can basically ignore it.
        for result in results {
            match result {
                Some(res) => {
                    if res.alive {
                        alive_keepers.push(res.idx);
                    }
                }
                None => {}
            }
        }
        return alive_keepers;
    }

    async fn ping_listener(&self) {
        let my_addr = self.addrs[self.idx].clone();
        let listener = TcpListener::bind(my_addr).await.unwrap();

        loop {
            let (socket, _addr) = listener.accept().await.unwrap();
            drop(socket);
            // Drops the socket, no need to send anything
        }
    }

    pub async fn ready(mut ready: Option<Sender<bool>>) -> TribResult<()> {
        if ready.is_some() {
            ready.as_mut().unwrap().send(true)?;
        }
        Ok(())
    }

    async fn shutdown_signal(shutdown: Option<Receiver<()>>) {
        if let Some(mut receiver) = shutdown {
            receiver.recv().await;
            println!("Shutdown signal received!");
        } else {
            future::pending::<()>().await;
        }
    }

    async fn handle_death(&self, c_idx: usize) {
        // WE HAVE VERIFIED THIS DONT TOUCH!!!
        // Node C dies
        /*
        |  1  |  2  |  3  |  4  |  5  |
              A     B     C     D     E

        |  1  |  2  |  3  ,  4  |  5  |
              A     B    xxx    D     E

        Changes:
        E: 4,5  -->  3,4,5
        D: 3,4  -->  2,3,4
        */

        // TODO: Parallelize with tokio.join!()

        log::info!("Handling death of {}", c_idx);
        let n = self.backs.len();

        let (d_client, d_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, c_idx + 1, false, true)
                .await
                .unwrap();
        let (e_client, _e_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, d_idx + 1, false, true)
                .await
                .unwrap();

        let (b_client, b_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, c_idx + n - 1, false, false)
                .await
                .unwrap();
        let (_a_client, a_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, b_idx + n - 1, false, false)
                .await
                .unwrap();

        log::info!("Indexes {} {} {} {} {}", a_idx, b_idx, c_idx, d_idx, _e_idx);

        if a_idx == b_idx {
            // We only have one node!
            return;
        }
        // Get 3 from D, give to E
        let keys3 = get_keys_between(&d_client, b_idx, c_idx, self.num_backs).await;
        log::info!("Keys {:?}", keys3.1);
        send_keys(&d_client, &e_client, &keys3).await;

        // Get 2 from B, give to D
        let keys2 = get_keys_between(&b_client, a_idx, b_idx, self.num_backs).await;
        log::info!("Keys {:?}", keys2.1);
        send_keys(&b_client, &d_client, &keys2).await;

        log::info!("Recovery done!!");
    }

    async fn handle_new_node(&self, c_idx: usize, addr: &str) {
        // WE HAVE VERIFIED THIS DONT TOUCH!!!
        // This node was dead, and is now alive.
        /*
            |  1  |  2  |  3  ,  4  |  5  |
                  A     B    xxx    D     E

            |  1  |  2  |  3  |  4  |  5  |
                  A     B     C     D     E

        Changes:
        C: _     --> 2,3
        D: 2,3,4 --> 3,4
        E: 3,4,5 --> 4,5
        */

        log::info!("K{} Handling new node {} {}", self.idx, c_idx, addr);
        let n = self.backs.len();
        let c_client = StorageClient::new(&format!("http://{}", addr));
        let (d_client, d_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, c_idx + 1, true, true)
                .await
                .unwrap();
        let (e_client, _e_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, d_idx + 1, true, true)
                .await
                .unwrap();

        let (_b_client, b_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, c_idx + n - 1, true, false)
                .await
                .unwrap();
        let (_a_client, a_idx, _) =
            common_util::find_alive_backend_helper(&self.backs, b_idx + n - 1, true, false)
                .await
                .unwrap();

        // Get 2,3 from D, give to C
        let keys23 = get_keys_between(&d_client, a_idx, c_idx, self.num_backs).await;
        send_keys(&d_client, &c_client, &keys23).await;
        mark_ready(&c_client).await;

        // Remove 2 from D
        let keys2 = (
            keys23
                .0
                .iter()
                .cloned()
                .filter(|k| in_key_range(&k, a_idx, b_idx, self.num_backs))
                .collect(),
            keys23
                .1
                .iter()
                .cloned()
                .filter(|k| in_key_range(&k, a_idx, b_idx, self.num_backs))
                .collect(),
        );
        remove_keys(&d_client, &keys2).await;

        // Remove 3 from E
        let keys3 = get_keys_between(&e_client, b_idx, c_idx, self.num_backs).await;
        remove_keys(&e_client, &keys3).await;
    }
}

struct KeeperCheckResult {
    idx: usize,
    alive: bool,
}

struct SyncResult {
    info: BackendInfo,
    clock: u64,
}

#[derive(Clone, Debug)]
struct BackendInfo {
    idx: usize,
    addr: String,
    state: BackendState,
}

#[derive(PartialEq, Clone, Debug, Copy)]
enum BackendState {
    DontCare,
    Unknown,
    Alive,
    Dead,
}
impl fmt::Display for BackendState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

async fn get_keys_between(
    client: &StorageClient,
    from_idx: usize,
    to_idx: usize,
    len: usize,
) -> (Vec<String>, Vec<String>) {
    // TO: Inclusive
    // FROM: Not Inclusive
    let emptyp = Pattern {
        prefix: String::from(""),
        suffix: String::from(""),
    };
    let (keys, list_keys) = tokio::join!(client.keys(&emptyp), client.list_keys(&emptyp));

    // TODO: Handle errors?
    (
        keys.unwrap()
            .0
            .into_iter()
            .filter(|k| in_key_range(k, from_idx, to_idx, len))
            .collect(),
        list_keys
            .unwrap()
            .0
            .into_iter()
            .filter(|k| in_key_range(k, from_idx, to_idx, len))
            .collect(),
    )
}

fn in_key_range(key: &str, from: usize, to: usize, len: usize) -> bool {
    if let Some(idx) = key.find("::") {
        let name = &key[..idx];
        let hash = common_util::hash_name(unescape(name)) as usize % len;
        log::info!("Checking key from{} to{} {} {}", from, to, name, hash);
        if from < to {
            let r = hash <= to && hash > from;
            log::info!("if {}", r);
            r
        } else {
            let r = hash > from || hash <= to;
            log::info!("else {}", r);
            r
        }
    } else {
        return false;
    }
}

async fn send_keys(
    from_client: &StorageClient,
    to_client: &StorageClient,
    keys: &(Vec<String>, Vec<String>),
) {
    // Deduplicate from other keepers.
    let mut set: JoinSet<()> = JoinSet::new();
    log::info!("Transfering {} -> {}", from_client.addr, to_client.addr);
    for key in &keys.1 {
        // NOTE: Only doing list_keys
        let key_clone = key.clone();
        let from_client_clone = from_client.clone();
        let to_client_clone = to_client.clone();
        set.spawn(async move {
            let list = from_client_clone.list_get(&key_clone).await.unwrap().0;
            let mut hash_set = HashSet::new();
            hash_set.extend(list);
            for value in hash_set {
                log::info!("Sending KV {} : {}", key_clone, &value);
                to_client_clone
                    .list_append(&KeyValue {
                        key: key_clone.clone(),
                        value,
                    })
                    .await
                    .unwrap();
            }
        });
    }

    while let Some(_) = set.join_next().await {}
}

async fn remove_keys(from_client: &StorageClient, keys: &(Vec<String>, Vec<String>)) {
    let mut set: JoinSet<()> = JoinSet::new();
    for key in &keys.1 {
        // NOTE: Only doing list_keys
        let key_clone = key.clone();
        let from_client_clone = from_client.clone();
        set.spawn(async move {
            let list = from_client_clone.list_get(&key_clone).await.unwrap().0;
            for value in list {
                from_client_clone
                    .list_remove(&KeyValue {
                        key: key_clone.clone(),
                        value,
                    })
                    .await
                    .unwrap();
            }
        });
    }

    while let Some(_) = set.join_next().await {}
}

async fn mark_ready(client: &StorageClient) {
    log::info!("Marking READY {}", client.addr);
    client
        .set(&KeyValue {
            key: String::from("READY_KEY"),
            value: String::from("READY"),
        })
        .await
        .unwrap();
}
