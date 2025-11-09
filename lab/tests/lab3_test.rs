use crate::lab2::common_util;
use async_trait::async_trait;
use env_logger::Builder;
use lab::{
    lab1::{self, client::StorageClient},
    lab2,
};
use log::LevelFilter;
use std::time::SystemTime;
use std::{io::Write, os::linux::raw::stat};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering::SeqCst},
        mpsc::Receiver,
        Arc,
    },
    time::{Duration, UNIX_EPOCH},
};
use tokio::{
    task::{JoinHandle, JoinSet},
    time,
};
use tribbler::{
    addr,
    colon::escape,
    config::Config,
    err::{TribResult, TribblerError},
    storage::{BinStorage, KeyList, KeyString, KeyValue, MemStorage, Pattern, Storage},
    trib::{self, Server, Trib, MAX_FOLLOWING, MAX_TRIB_FETCH},
};

const BACK_ADDRS: [&str; 300] = [
    "127.0.0.1:30011",
    "127.0.0.1:30012",
    "127.0.0.1:30013",
    "127.0.0.1:30014",
    "127.0.0.1:30015",
    "127.0.0.1:30016",
    "127.0.0.1:30017",
    "127.0.0.1:30018",
    "127.0.0.1:30019",
    "127.0.0.1:30020",
    "127.0.0.1:30021",
    "127.0.0.1:30022",
    "127.0.0.1:30023",
    "127.0.0.1:30024",
    "127.0.0.1:30025",
    "127.0.0.1:30026",
    "127.0.0.1:30027",
    "127.0.0.1:30028",
    "127.0.0.1:30029",
    "127.0.0.1:30030",
    "127.0.0.1:30031",
    "127.0.0.1:30032",
    "127.0.0.1:30033",
    "127.0.0.1:30034",
    "127.0.0.1:30035",
    "127.0.0.1:30036",
    "127.0.0.1:30037",
    "127.0.0.1:30038",
    "127.0.0.1:30039",
    "127.0.0.1:30040",
    "127.0.0.1:30041",
    "127.0.0.1:30042",
    "127.0.0.1:30043",
    "127.0.0.1:30044",
    "127.0.0.1:30045",
    "127.0.0.1:30046",
    "127.0.0.1:30047",
    "127.0.0.1:30048",
    "127.0.0.1:30049",
    "127.0.0.1:30050",
    "127.0.0.1:30051",
    "127.0.0.1:30052",
    "127.0.0.1:30053",
    "127.0.0.1:30054",
    "127.0.0.1:30055",
    "127.0.0.1:30056",
    "127.0.0.1:30057",
    "127.0.0.1:30058",
    "127.0.0.1:30059",
    "127.0.0.1:30060",
    "127.0.0.1:30061",
    "127.0.0.1:30062",
    "127.0.0.1:30063",
    "127.0.0.1:30064",
    "127.0.0.1:30065",
    "127.0.0.1:30066",
    "127.0.0.1:30067",
    "127.0.0.1:30068",
    "127.0.0.1:30069",
    "127.0.0.1:30070",
    "127.0.0.1:30071",
    "127.0.0.1:30072",
    "127.0.0.1:30073",
    "127.0.0.1:30074",
    "127.0.0.1:30075",
    "127.0.0.1:30076",
    "127.0.0.1:30077",
    "127.0.0.1:30078",
    "127.0.0.1:30079",
    "127.0.0.1:30080",
    "127.0.0.1:30081",
    "127.0.0.1:30082",
    "127.0.0.1:30083",
    "127.0.0.1:30084",
    "127.0.0.1:30085",
    "127.0.0.1:30086",
    "127.0.0.1:30087",
    "127.0.0.1:30088",
    "127.0.0.1:30089",
    "127.0.0.1:30090",
    "127.0.0.1:30091",
    "127.0.0.1:30092",
    "127.0.0.1:30093",
    "127.0.0.1:30094",
    "127.0.0.1:30095",
    "127.0.0.1:30096",
    "127.0.0.1:30097",
    "127.0.0.1:30098",
    "127.0.0.1:30099",
    "127.0.0.1:30100",
    "127.0.0.1:30101",
    "127.0.0.1:30102",
    "127.0.0.1:30103",
    "127.0.0.1:30104",
    "127.0.0.1:30105",
    "127.0.0.1:30106",
    "127.0.0.1:30107",
    "127.0.0.1:30108",
    "127.0.0.1:30109",
    "127.0.0.1:30110",
    "127.0.0.1:30111",
    "127.0.0.1:30112",
    "127.0.0.1:30113",
    "127.0.0.1:30114",
    "127.0.0.1:30115",
    "127.0.0.1:30116",
    "127.0.0.1:30117",
    "127.0.0.1:30118",
    "127.0.0.1:30119",
    "127.0.0.1:30120",
    "127.0.0.1:30121",
    "127.0.0.1:30122",
    "127.0.0.1:30123",
    "127.0.0.1:30124",
    "127.0.0.1:30125",
    "127.0.0.1:30126",
    "127.0.0.1:30127",
    "127.0.0.1:30128",
    "127.0.0.1:30129",
    "127.0.0.1:30130",
    "127.0.0.1:30131",
    "127.0.0.1:30132",
    "127.0.0.1:30133",
    "127.0.0.1:30134",
    "127.0.0.1:30135",
    "127.0.0.1:30136",
    "127.0.0.1:30137",
    "127.0.0.1:30138",
    "127.0.0.1:30139",
    "127.0.0.1:30140",
    "127.0.0.1:30141",
    "127.0.0.1:30142",
    "127.0.0.1:30143",
    "127.0.0.1:30144",
    "127.0.0.1:30145",
    "127.0.0.1:30146",
    "127.0.0.1:30147",
    "127.0.0.1:30148",
    "127.0.0.1:30149",
    "127.0.0.1:30150",
    "127.0.0.1:30151",
    "127.0.0.1:30152",
    "127.0.0.1:30153",
    "127.0.0.1:30154",
    "127.0.0.1:30155",
    "127.0.0.1:30156",
    "127.0.0.1:30157",
    "127.0.0.1:30158",
    "127.0.0.1:30159",
    "127.0.0.1:30160",
    "127.0.0.1:30161",
    "127.0.0.1:30162",
    "127.0.0.1:30163",
    "127.0.0.1:30164",
    "127.0.0.1:30165",
    "127.0.0.1:30166",
    "127.0.0.1:30167",
    "127.0.0.1:30168",
    "127.0.0.1:30169",
    "127.0.0.1:30170",
    "127.0.0.1:30171",
    "127.0.0.1:30172",
    "127.0.0.1:30173",
    "127.0.0.1:30174",
    "127.0.0.1:30175",
    "127.0.0.1:30176",
    "127.0.0.1:30177",
    "127.0.0.1:30178",
    "127.0.0.1:30179",
    "127.0.0.1:30180",
    "127.0.0.1:30181",
    "127.0.0.1:30182",
    "127.0.0.1:30183",
    "127.0.0.1:30184",
    "127.0.0.1:30185",
    "127.0.0.1:30186",
    "127.0.0.1:30187",
    "127.0.0.1:30188",
    "127.0.0.1:30189",
    "127.0.0.1:30190",
    "127.0.0.1:30191",
    "127.0.0.1:30192",
    "127.0.0.1:30193",
    "127.0.0.1:30194",
    "127.0.0.1:30195",
    "127.0.0.1:30196",
    "127.0.0.1:30197",
    "127.0.0.1:30198",
    "127.0.0.1:30199",
    "127.0.0.1:30200",
    "127.0.0.1:30201",
    "127.0.0.1:30202",
    "127.0.0.1:30203",
    "127.0.0.1:30204",
    "127.0.0.1:30205",
    "127.0.0.1:30206",
    "127.0.0.1:30207",
    "127.0.0.1:30208",
    "127.0.0.1:30209",
    "127.0.0.1:30210",
    "127.0.0.1:30211",
    "127.0.0.1:30212",
    "127.0.0.1:30213",
    "127.0.0.1:30214",
    "127.0.0.1:30215",
    "127.0.0.1:30216",
    "127.0.0.1:30217",
    "127.0.0.1:30218",
    "127.0.0.1:30219",
    "127.0.0.1:30220",
    "127.0.0.1:30221",
    "127.0.0.1:30222",
    "127.0.0.1:30223",
    "127.0.0.1:30224",
    "127.0.0.1:30225",
    "127.0.0.1:30226",
    "127.0.0.1:30227",
    "127.0.0.1:30228",
    "127.0.0.1:30229",
    "127.0.0.1:30230",
    "127.0.0.1:30231",
    "127.0.0.1:30232",
    "127.0.0.1:30233",
    "127.0.0.1:30234",
    "127.0.0.1:30235",
    "127.0.0.1:30236",
    "127.0.0.1:30237",
    "127.0.0.1:30238",
    "127.0.0.1:30239",
    "127.0.0.1:30240",
    "127.0.0.1:30241",
    "127.0.0.1:30242",
    "127.0.0.1:30243",
    "127.0.0.1:30244",
    "127.0.0.1:30245",
    "127.0.0.1:30246",
    "127.0.0.1:30247",
    "127.0.0.1:30248",
    "127.0.0.1:30249",
    "127.0.0.1:30250",
    "127.0.0.1:30251",
    "127.0.0.1:30252",
    "127.0.0.1:30253",
    "127.0.0.1:30254",
    "127.0.0.1:30255",
    "127.0.0.1:30256",
    "127.0.0.1:30257",
    "127.0.0.1:30258",
    "127.0.0.1:30259",
    "127.0.0.1:30260",
    "127.0.0.1:30261",
    "127.0.0.1:30262",
    "127.0.0.1:30263",
    "127.0.0.1:30264",
    "127.0.0.1:30265",
    "127.0.0.1:30266",
    "127.0.0.1:30267",
    "127.0.0.1:30268",
    "127.0.0.1:30269",
    "127.0.0.1:30270",
    "127.0.0.1:30271",
    "127.0.0.1:30272",
    "127.0.0.1:30273",
    "127.0.0.1:30274",
    "127.0.0.1:30275",
    "127.0.0.1:30276",
    "127.0.0.1:30277",
    "127.0.0.1:30278",
    "127.0.0.1:30279",
    "127.0.0.1:30280",
    "127.0.0.1:30281",
    "127.0.0.1:30282",
    "127.0.0.1:30283",
    "127.0.0.1:30284",
    "127.0.0.1:30285",
    "127.0.0.1:30286",
    "127.0.0.1:30287",
    "127.0.0.1:30288",
    "127.0.0.1:30289",
    "127.0.0.1:30290",
    "127.0.0.1:30291",
    "127.0.0.1:30292",
    "127.0.0.1:30293",
    "127.0.0.1:30294",
    "127.0.0.1:30295",
    "127.0.0.1:30296",
    "127.0.0.1:30297",
    "127.0.0.1:30298",
    "127.0.0.1:30299",
    "127.0.0.1:30300",
    "127.0.0.1:30301",
    "127.0.0.1:30302",
    "127.0.0.1:30303",
    "127.0.0.1:30304",
    "127.0.0.1:30305",
    "127.0.0.1:30306",
    "127.0.0.1:30307",
    "127.0.0.1:30308",
    "127.0.0.1:30309",
    "127.0.0.1:30310",
];
const KEEPER_ADDRS: [&str; 10] = [
    "127.0.0.1:30001",
    "127.0.0.1:30002",
    "127.0.0.1:30003",
    "127.0.0.1:30004",
    "127.0.0.1:30005",
    "127.0.0.1:30006",
    "127.0.0.1:30007",
    "127.0.0.1:30008",
    "127.0.0.1:30009",
    "127.0.0.1:30010",
];
fn test_config() -> Config {
    Config {
        backs: Vec::from_iter(BACK_ADDRS.iter().map(|x| String::from(*x))),
        keepers: Vec::from_iter(KEEPER_ADDRS.iter().map(|x| String::from(*x))),
    }
}
fn small_config(num_backs: usize, num_keeps: usize) -> Config {
    Config {
        backs: Vec::from_iter(BACK_ADDRS.iter().take(num_backs).map(|x| String::from(*x))),
        keepers: Vec::from_iter(
            KEEPER_ADDRS
                .iter()
                .take(num_keeps)
                .map(|x| String::from(*x)),
        ),
    }
}

#[derive(Debug)]
struct BackHandler {
    shutdown: tokio::sync::mpsc::Sender<()>,
    ready: Receiver<bool>,
    proc: JoinHandle<TribResult<()>>,
    addr: String,
    idx: usize,
}

impl BackHandler {
    async fn new(cfg: &Config, idx: usize, store: Box<dyn Storage + Send + Sync>) -> Self {
        let (rtx, rrx) = std::sync::mpsc::channel();
        let (stx, srx) = tokio::sync::mpsc::channel(1);
        let cfg = cfg.back_config(idx, store, Some(rtx), Some(srx));
        let addr = cfg.addr.clone();
        let handle = tokio::spawn(lab1::serve_back(cfg));
        BackHandler {
            shutdown: stx,
            ready: rrx,
            proc: handle,
            addr,
            idx,
        }
    }
}

struct KeeperHandler {
    shutdown: tokio::sync::mpsc::Sender<()>,
    ready: Receiver<bool>,
    proc: JoinHandle<TribResult<()>>,
    addr: String,
    idx: usize,
}

impl KeeperHandler {
    async fn new(cfg: &Config, idx: usize) -> TribResult<Self> {
        let (rtx, rrx) = std::sync::mpsc::channel();
        let (stx, srx) = tokio::sync::mpsc::channel(1);
        let cfg = cfg.keeper_config(idx, Some(rtx), Some(srx))?;
        let addr = cfg.addr().to_string();
        let handle = tokio::spawn(lab2::serve_keeper(cfg));
        Ok(KeeperHandler {
            shutdown: stx,
            ready: rrx,
            proc: handle,
            addr: String::from(addr),
            idx,
        })
    }
}

struct SystemHandler {
    total_config: Config,
    backs: Vec<BackHandler>,
    keepers: Vec<KeeperHandler>,
    stores: Vec<Arc<TracingStorage<MemStorage>>>,
    bins_client: Box<dyn BinStorage>,
    front: Box<dyn Server>,
}

impl SystemHandler {
    fn client(&self) -> &Box<dyn BinStorage> {
        &self.bins_client
    }

    async fn new_front(&self) -> TribResult<Box<dyn Server + Send + Sync>> {
        let bc = self.new_bin_client().await?;
        lab2::new_front(bc).await
    }

    async fn new_bin_client(&self) -> TribResult<Box<dyn BinStorage>> {
        lab2::new_bin_client(self.backs.iter().map(|x| x.addr.to_string()).collect()).await
    }

    fn get_back(&self, idx: usize) -> Option<(&BackHandler, Arc<TracingStorage<MemStorage>>)> {
        match self.backs.iter().enumerate().find(|(_, b)| b.idx == idx) {
            Some((i, b)) => Some((b, self.stores[i].clone())),
            None => None,
        }
    }

    fn get_keep(&self, idx: usize) -> Option<&KeeperHandler> {
        self.keepers.iter().find(|k| k.idx == idx)
    }

    async fn spawn_backend(&mut self, idx: usize) -> bool {
        if let Some(_) = self.backs.iter().find(|b| b.idx == idx) {
            return false;
        }

        let store = Arc::new(TracingStorage::new(MemStorage::default()));
        let wrapper = StorageWrapper::new(store.clone());
        let bh = BackHandler::new(&self.total_config, idx, Box::new(wrapper)).await;
        // let _ = bh.ready.recv();
        self.backs.push(bh);
        self.stores.push(store.clone());
        return true;
    }

    async fn kill_backend(&mut self, idx: usize) -> bool {
        if let Some((found_idx, bh)) = self.backs.iter().enumerate().find(|(_, b)| b.idx == idx) {
            match bh.shutdown.send(()).await {
                Ok(_) => {
                    self.backs.remove(found_idx);
                    self.stores.remove(found_idx);
                    true
                }
                Err(_) => false,
            }
        } else {
            return false;
        }
        // todo remove
    }

    async fn spawn_keeper(&mut self, idx: usize) -> bool {
        if let Some(_) = self.keepers.iter().find(|k| k.idx == idx) {
            return false;
        }
        self.keepers
            .push(KeeperHandler::new(&self.total_config, idx).await.unwrap());
        return true;
    }

    async fn kill_keeper(&mut self, idx: usize) -> bool {
        if let Some((found_idx, kh)) = self.keepers.iter().enumerate().find(|(_, k)| k.idx == idx) {
            match kh.shutdown.send(()).await {
                Ok(_) => {
                    self.keepers.remove(found_idx);
                    true
                }
                Err(_) => false,
            }
        } else {
            return false;
        }
    }
}

struct SetupConfig {
    backs: usize,
    keepers: usize,
}

#[derive(Debug, Default)]
struct OpStats {
    get: AtomicU64,
    set: AtomicU64,
    keys: AtomicU64,
    list_get: AtomicU64,
    list_append: AtomicU64,
    list_remove: AtomicU64,
    list_keys: AtomicU64,
    clock: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

impl OpStats {
    fn clear(&self) {
        self.get.store(0, SeqCst);
        self.set.store(0, SeqCst);
        self.keys.store(0, SeqCst);
        self.list_get.store(0, SeqCst);
        self.list_append.store(0, SeqCst);
        self.list_remove.store(0, SeqCst);
        self.list_keys.store(0, SeqCst);
        self.bytes_read.store(0, SeqCst);
        self.bytes_written.store(0, SeqCst);
    }
}

pub struct TracingStorage<T: Storage> {
    inner: T,
    stats: OpStats,
}

impl<T: Storage> TracingStorage<T> {
    fn new(inner: T) -> Self {
        TracingStorage {
            inner,
            stats: OpStats::default(),
        }
    }

    fn clear(&self) {
        self.stats.clear();
    }
}

struct ReadOpStats {
    get: u64,
    set: u64,
    keys: u64,
    list_get: u64,
    list_append: u64,
    list_remove: u64,
    list_keys: u64,
    clock: u64,
    bytes_read: u64,
    bytes_written: u64,
}

impl<T: Storage> TracingStorage<T> {
    fn get_stats(&self) -> ReadOpStats {
        return self.stats.get_stats();
    }
}

impl OpStats {
    fn get_stats(&self) -> ReadOpStats {
        return ReadOpStats {
            get: self.get.fetch_add(0, SeqCst),
            set: self.set.fetch_add(0, SeqCst),
            keys: self.keys.fetch_add(0, SeqCst),
            list_get: self.list_get.fetch_add(0, SeqCst),
            list_append: self.list_append.fetch_add(0, SeqCst),
            list_remove: self.list_remove.fetch_add(0, SeqCst),
            list_keys: self.list_keys.fetch_add(0, SeqCst),
            clock: self.clock.fetch_add(0, SeqCst),
            bytes_read: self.bytes_read.fetch_add(0, SeqCst),
            bytes_written: self.bytes_written.fetch_add(0, SeqCst),
        };
    }
}

#[async_trait]
impl<T: Storage> KeyString for TracingStorage<T> {
    async fn get(&self, key: &str) -> TribResult<Option<String>> {
        let _ = self.stats.get.fetch_add(1, SeqCst);
        let r = self.inner.get(key).await;
        if let Ok(Some(ref x)) = r {
            let _ = self.stats.bytes_read.fetch_add(x.len() as u64, SeqCst);
        }
        r
    }

    async fn set(&self, kv: &tribbler::storage::KeyValue) -> TribResult<bool> {
        let _ = self.stats.set.fetch_add(1, SeqCst);
        let r = self.inner.set(kv).await;
        if let Ok(true) = r {
            let _ = self
                .stats
                .bytes_written
                .fetch_add(kv.value.len() as u64, SeqCst);
        }
        r
    }

    async fn keys(&self, p: &tribbler::storage::Pattern) -> TribResult<tribbler::storage::List> {
        let _ = self.stats.keys.fetch_add(1, SeqCst);
        self.inner.keys(p).await
    }
}

#[async_trait]
impl<T: Storage> KeyList for TracingStorage<T> {
    async fn list_get(&self, key: &str) -> TribResult<tribbler::storage::List> {
        let _ = self.stats.list_get.fetch_add(1, SeqCst);
        let r = self.inner.list_get(key).await;
        if let Ok(ref x) = r {
            let bytes = x.0.iter().map(|x| x.as_bytes().len() as u64).sum();
            let _ = self.stats.bytes_read.fetch_add(bytes, SeqCst);
        }
        r
    }

    async fn list_append(&self, kv: &tribbler::storage::KeyValue) -> TribResult<bool> {
        let _ = self.stats.list_append.fetch_add(1, SeqCst);
        let r = self.inner.list_append(kv).await;
        if let Ok(true) = r {
            let _ = self
                .stats
                .bytes_written
                .fetch_add(kv.value.as_bytes().len() as u64, SeqCst);
        }
        r
    }

    async fn list_remove(&self, kv: &tribbler::storage::KeyValue) -> TribResult<u32> {
        let _ = self.stats.list_remove.fetch_add(1, SeqCst);
        self.inner.list_remove(kv).await
    }

    async fn list_keys(
        &self,
        p: &tribbler::storage::Pattern,
    ) -> TribResult<tribbler::storage::List> {
        let _ = self.stats.list_keys.fetch_add(1, SeqCst);
        self.inner.list_keys(p).await
    }
}

#[async_trait]
impl<T: Storage> Storage for TracingStorage<T> {
    async fn clock(&self, at_least: u64) -> TribResult<u64> {
        let _ = self.stats.clock.fetch_add(1, SeqCst);
        self.inner.clock(at_least).await
    }
}

struct StorageWrapper {
    inner: Arc<dyn Storage>,
}

impl StorageWrapper {
    fn new(inner: Arc<dyn Storage>) -> Self {
        StorageWrapper { inner }
    }
}

#[async_trait]
impl KeyString for StorageWrapper {
    async fn get(&self, key: &str) -> TribResult<Option<String>> {
        self.inner.get(key).await
    }

    async fn set(&self, kv: &tribbler::storage::KeyValue) -> TribResult<bool> {
        self.inner.set(kv).await
    }

    async fn keys(&self, p: &tribbler::storage::Pattern) -> TribResult<tribbler::storage::List> {
        self.inner.keys(p).await
    }
}

#[async_trait]
impl KeyList for StorageWrapper {
    async fn list_get(&self, key: &str) -> TribResult<tribbler::storage::List> {
        self.inner.list_get(key).await
    }

    async fn list_append(&self, kv: &tribbler::storage::KeyValue) -> TribResult<bool> {
        self.inner.list_append(kv).await
    }

    async fn list_remove(&self, kv: &tribbler::storage::KeyValue) -> TribResult<u32> {
        self.inner.list_remove(kv).await
    }

    async fn list_keys(
        &self,
        p: &tribbler::storage::Pattern,
    ) -> TribResult<tribbler::storage::List> {
        self.inner.list_keys(p).await
    }
}

#[async_trait]
impl Storage for StorageWrapper {
    async fn clock(&self, at_least: u64) -> TribResult<u64> {
        self.inner.clock(at_least).await
    }
}

async fn setup_with(total_config: Config, spawn_config: SetupConfig) -> TribResult<SystemHandler> {
    // might already be initialized, try anyways
    configure_logging();
    let mut stores = vec![];
    let mut bh = vec![];
    for (idx, _) in total_config
        .backs
        .iter()
        .take(spawn_config.backs)
        .enumerate()
    {
        let store = Arc::new(TracingStorage::new(MemStorage::default()));
        let wrapper = StorageWrapper::new(store.clone());
        bh.push(BackHandler::new(&total_config, idx, Box::new(wrapper)).await);
        stores.push(store.clone());
    }
    println!("Creating Keepers");
    let mut kh = vec![];
    for (idx, _) in total_config
        .keepers
        .iter()
        .take(spawn_config.keepers)
        .enumerate()
    {
        kh.push(KeeperHandler::new(&total_config, idx).await?)
    }
    println!("Creating BinStorage");
    let bins_client = lab2::new_bin_client(total_config.backs.clone()).await?;
    println!("Creating Front");
    let front = lab2::new_front(bins_client).await?;
    println!("Creating Second Storage");
    let bins_client = lab2::new_bin_client(total_config.backs.clone()).await?;
    println!("Done");
    // give the keeper and client time to synchronize
    let _ = tokio::time::sleep(Duration::from_millis(2000)).await;
    Ok(SystemHandler {
        total_config,
        backs: bh,
        keepers: kh,
        stores,
        bins_client,
        front,
    })
}
async fn setup() -> TribResult<SystemHandler> {
    let tc = test_config();
    setup_with(
        tc.clone(),
        SetupConfig {
            backs: tc.backs.len(),
            keepers: tc.keepers.len(),
        },
    )
    .await
}

fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: String::from(k),
        value: String::from(v),
    }
}

fn p(p: &str, s: &str) -> Pattern {
    Pattern {
        prefix: String::from(p),
        suffix: String::from(s),
    }
}

fn configure_logging() {
    let _ = Builder::new()
        .is_test(true)
        .format(|buf, record| {
            writeln!(
                buf,
                "{} [{}] - {}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
                record.level(),
                record.args()
            )
        })
        .filter(None, LevelFilter::Info)
        .try_init();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_basic_bootstrapping_1b1k() -> TribResult<()> {
    // One keeper, One backend.
    let handler = setup_with(
        small_config(1, 1),
        SetupConfig {
            backs: 1,
            keepers: 1,
        },
    )
    .await?;
    log::info!("Hello world");

    println!("Num Backs {}", handler.backs.len());

    let client = StorageClient::new(&format!("http://{}", handler.backs[0].addr));
    assert_eq!("READY", client.get("READY_KEY").await?.unwrap());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_basic_bootstrapping_5b1k() -> TribResult<()> {
    // One keeper, One backend.
    let nb = 5;
    let nk = 1;
    let handler = setup_with(
        small_config(nb, nk),
        SetupConfig {
            backs: nb,
            keepers: nk,
        },
    )
    .await?;

    println!("Num Backs {}", handler.backs.len());

    for c in handler.backs {
        let client = StorageClient::new(&format!("http://{}", c.addr));
        assert_eq!("READY", client.get("READY_KEY").await?.unwrap());
    }

    Ok(())
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_basic_bootstrapping_1b3k() -> TribResult<()> {
    // One keeper, One backend.
    let nb = 1;
    let nk = 3;
    let handler = setup_with(
        small_config(nb, nk),
        SetupConfig {
            backs: nb,
            keepers: nk,
        },
    )
    .await?;
    println!("Num Backs {}", handler.backs.len());

    for c in handler.backs {
        let client = StorageClient::new(&format!("http://{}", c.addr));
        assert_eq!("READY", client.get("READY_KEY").await?.unwrap());
    }

    Ok(())
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_basic_bootstrapping_10b10k() -> TribResult<()> {
    // One keeper, One backend.
    let nb = 10;
    let nk = 10;
    let handler = setup_with(
        small_config(nb, nk),
        SetupConfig {
            backs: nb,
            keepers: nk,
        },
    )
    .await?;
    println!("Num Backs {}", handler.backs.len());

    for c in handler.backs {
        let client = StorageClient::new(&format!("http://{}", c.addr));
        assert_eq!("READY", client.get("READY_KEY").await?.unwrap());
    }

    Ok(())
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_basic_bootstrapping_300b10k() -> TribResult<()> {
    // One keeper, One backend.
    let nb = 300;
    let nk = 10;
    let handler = setup_with(
        small_config(nb, nk),
        SetupConfig {
            backs: nb,
            keepers: nk,
        },
    )
    .await?;

    for c in handler.backs {
        let client = StorageClient::new(&format!("http://{}", c.addr));
        assert_eq!("READY", client.get("READY_KEY").await?.unwrap());
    }

    Ok(())
}

// #[ignore = "testing passes"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_clock_sync_10b1k() -> TribResult<()> {
    // One keeper, One backend.
    let nb = 10;
    let nk = 1;
    let handler = setup_with(
        small_config(nb, nk),
        SetupConfig {
            backs: nb,
            keepers: nk,
        },
    )
    .await?;
    let mut max_clk = 0;
    let backs = handler.stores;
    //test for 10 seconds atleast
    for _ in 1..11 {
        let mut max_clk_for_round = max_clk;
        let _ = tokio::time::sleep(Duration::from_millis(1000)).await;
        for store_idx in 0..nb {
            let clk = backs[store_idx].inner.clock(0).await?;
            assert_eq!(true, clk >= max_clk_for_round);
            max_clk_for_round = clk; // ensure the clock doesnt lag
        }
        assert_eq!(true, max_clk_for_round > max_clk);
        max_clk = max_clk_for_round;
    }

    Ok(())
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_clock_sync_300b10k() -> TribResult<()> {
    // One keeper, One backend.
    let nb = 300;
    let nk = 10;
    let handler = setup_with(
        small_config(nb, nk),
        SetupConfig {
            backs: nb,
            keepers: nk,
        },
    )
    .await?;
    let mut max_clk = 0;
    let backs = handler.stores;
    //test for 10 seconds atleast
    for _ in 1..11 {
        let mut max_clk_for_round = max_clk;
        let _ = tokio::time::sleep(Duration::from_millis(2000)).await;
        for store_idx in 0..nb {
            let clk = backs[store_idx].inner.clock(0).await?;
            log::info!("{} round_max:{} clk: {}", store_idx, max_clk, clk);
            assert_eq!(true, clk > max_clk);
            max_clk_for_round = clk; // ensure the clock doesnt lag
        }
        assert_eq!(true, max_clk_for_round > max_clk);
        max_clk = max_clk_for_round;
    }

    Ok(())
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_kill_spawn_get() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 10),
        SetupConfig {
            backs: 5,
            keepers: 5,
        },
    )
    .await?;

    for (i, c) in handler.stores.iter().enumerate() {
        // let client = StorageClient::new(&format!("http://{}", c.addr));
        // assert_eq!("READY", client.get("READY_KEY").await?.unwrap());
        log::info!("Store {}", i);
        assert_eq!("READY", c.inner.get("READY_KEY").await?.unwrap());
    }

    assert!(handler.spawn_backend(7).await);
    let new_back = handler.get_back(7).unwrap().1;
    assert_eq!(None, new_back.inner.get("READY_KEY").await?); // Technically possible if keeper super lucky.

    time::sleep(Duration::from_secs(2)).await;
    assert_eq!("READY", new_back.inner.get("READY_KEY").await?.unwrap());

    assert!(handler.kill_backend(4).await);
    time::sleep(Duration::from_secs(5)).await;
    assert!(handler.spawn_backend(4).await);
    let back5 = handler.get_back(4).unwrap().1;
    assert_eq!(None, back5.inner.get("READY_KEY").await?);

    time::sleep(Duration::from_secs(2)).await;
    assert_eq!("READY", back5.inner.get("READY_KEY").await?.unwrap());
    Ok(())
}

fn wrap_key_str(name: &str, key: &str) -> String {
    return format!("{}::{}|;|;{}", name, "KEY_STRING_LOG", key);
}

fn unwrap_data(data: &str) -> String {
    let entry: lab2::log_entry::LogEntry = serde_json::from_str(data).unwrap();
    return entry.value;
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_basic_dying() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 1),
        SetupConfig {
            backs: 3,
            keepers: 1,
        },
    )
    .await?;

    let client0 = handler.bins_client.bin("#").await?;
    client0
        .set(&KeyValue {
            key: String::from("Client0"),
            value: String::from("Data #"),
        })
        .await?;

    let client1 = handler.bins_client.bin("m").await?;
    client1
        .set(&KeyValue {
            key: String::from("Client1"),
            value: String::from("Data M"),
        })
        .await?;

    let client2 = handler.bins_client.bin("b").await?;
    client2
        .set(&KeyValue {
            key: String::from("Client2"),
            value: String::from("Data B"),
        })
        .await?;

    // let client3 = handler.bins_client.bin("a").await?;
    // client3.set(&KeyValue { key: String::from("Client3"), value: String::from("Data A") }).await?;

    log::info!(
        "Addrs {} {} {}",
        handler.backs[0].addr,
        handler.backs[1].addr,
        handler.backs[2].addr
    );
    let s0 = handler.stores[0].clone();

    log::info!(
        "Keys s0 {:?}",
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
    );

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_str("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.stores[1].clone();
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_str("b", "Client2"))
        .await?
        .0
        .is_empty());

    let s2 = handler.stores[2].clone();
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_str("#", "Client0"))
        .await?
        .0
        .is_empty());

    handler.kill_backend(1).await;
    time::sleep(Duration::from_secs(3)).await; // may need to increase

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    handler.spawn_backend(1).await;
    time::sleep(Duration::from_secs(3)).await; // may need to increase

    // Checking removal
    let s0 = handler.get_back(0).unwrap().1;

    log::info!(
        "Keys s0 {:?}",
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
    );

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_str("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.get_back(1).unwrap().1;
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_str("b", "Client2"))
        .await?
        .0
        .is_empty());

    let s2 = handler.get_back(2).unwrap().1;
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_str("#", "Client0"))
        .await?
        .0
        .is_empty());

    Ok(())
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_double_replication() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 5),
        SetupConfig {
            backs: 3,
            keepers: 5,
        },
    )
    .await?;

    let client0 = handler.bins_client.bin("#").await?;
    client0
        .set(&KeyValue {
            key: String::from("Client0"),
            value: String::from("Data #"),
        })
        .await?;

    let client1 = handler.bins_client.bin("m").await?;
    client1
        .set(&KeyValue {
            key: String::from("Client1"),
            value: String::from("Data M"),
        })
        .await?;

    let client2 = handler.bins_client.bin("b").await?;
    client2
        .set(&KeyValue {
            key: String::from("Client2"),
            value: String::from("Data B"),
        })
        .await?;

    // let client3 = handler.bins_client.bin("a").await?;
    // client3.set(&KeyValue { key: String::from("Client3"), value: String::from("Data A") }).await?;

    log::info!(
        "Addrs {} {} {}",
        handler.backs[0].addr,
        handler.backs[1].addr,
        handler.backs[2].addr
    );
    let s0 = handler.stores[0].clone();

    log::info!(
        "Keys s0 {:?}",
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
    );

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_str("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.stores[1].clone();
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_str("b", "Client2"))
        .await?
        .0
        .is_empty());

    let s2 = handler.stores[2].clone();
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_str("#", "Client0"))
        .await?
        .0
        .is_empty());

    handler.kill_backend(1).await;
    time::sleep(Duration::from_secs(10)).await; // may need to increase

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );

    assert_eq!(
        s0.inner
            .list_get(&wrap_key_str("m", "Client1"))
            .await?
            .0
            .len(),
        2
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[1].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    assert_eq!(
        s2.inner
            .list_get(&wrap_key_str("#", "Client0"))
            .await?
            .0
            .len(),
        2
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[1].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    handler.spawn_backend(1).await;
    time::sleep(Duration::from_secs(10)).await; // may need to increase

    // Checking removal
    let s0 = handler.get_back(0).unwrap().1;
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_str("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.get_back(1).unwrap().1;
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_str("b", "Client2"))
        .await?
        .0
        .is_empty());

    let s2 = handler.get_back(2).unwrap().1;
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_str("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_str("#", "Client0"))
        .await?
        .0
        .is_empty());

    Ok(())
}

// NOTE: This test requires manual verification of prints from keeper...
#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_keeper_sanity() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 5),
        SetupConfig {
            backs: 3,
            keepers: 5,
        },
    )
    .await?;

    time::sleep(Duration::from_secs(5)).await;
    // 0: 0,5  9,4

    log::info!("KILLING KEEPER 2");
    handler.kill_keeper(2).await;
    time::sleep(Duration::from_secs(5)).await;

    log::info!("SPAWNING KEEPER 2");
    handler.spawn_keeper(2).await;
    time::sleep(Duration::from_secs(5)).await;

    assert!(false);
    Ok(())
}

// Stress Test!!
async fn create_fans(
    addrs: &Vec<String>,
    user: String,
    count: usize,
    follow: bool,
    signup: bool,
) -> Vec<String> {
    assert!(count % 10 == 0);
    let fans: Vec<String> = (0..count)
        .into_iter()
        .map(|i| format!("fan{}", i))
        .collect();

    let mut set: JoinSet<TribResult<String>> = JoinSet::new();

    for j in 0..(count / 10) {
        let these_fans = &fans[j * 10..(j + 1) * 10];
        for f in these_fans {
            let fclone = f.clone();
            let addr_clone = addrs.clone();
            let user_clone = user.clone();
            set.spawn(async move {
                let bins_client = lab2::new_bin_client(addr_clone).await?;
                let myfront = lab2::new_front(bins_client).await?;
                if signup {
                    myfront.sign_up(&fclone).await?;
                }
                if follow {
                    myfront.follow(&user_clone, &fclone).await?;
                } else {
                    myfront.unfollow(&user_clone, &fclone).await?;
                }
                Ok(fclone)
            });
        }
        while let Some(req) = set.join_next().await {
            match req {
                Ok(Ok(ref res)) => println!("{}", res),
                Ok(Err(ref terr)) => println!("ERR {}", terr),
                _ => panic!("Join Error"),
            };
            assert!(req.unwrap().is_ok());
        }
    }

    fans
}

#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_some_followers() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 5),
        SetupConfig {
            backs: 3,
            keepers: 5,
        },
    )
    .await?;
    let addrs: Vec<String> = handler.total_config.backs.clone();
    println!("{:?}", addrs);

    let num_followers = 10;
    let user = "dziper";
    handler.front.sign_up(user).await?;

    let fans = create_fans(&addrs, user.to_string(), num_followers, true, true).await;

    assert!(handler.front.is_following(user, &fans[0]).await.unwrap());
    assert!(handler.front.is_following(user, &fans[4]).await.unwrap());

    let back_idx_to_kill = common_util::hash_name(format!("{}::{}", "USERS", user)) as usize % 10;
    handler.kill_backend(back_idx_to_kill).await;

    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(handler.front.is_following(user, &fans[1]).await.unwrap());
    let (u1, u2) = tokio::join!(
        handler.front.unfollow(user, &fans[1]),
        handler.front.unfollow(user, &fans[1])
    );
    assert!(u1.is_err() ^ u2.is_err()); // Exactly one unfollow succeeded.
    assert!(handler.front.is_following(user, &fans[2]).await.unwrap());

    handler.spawn_backend(back_idx_to_kill).await;
    handler.kill_keeper(back_idx_to_kill % 5).await;

    tokio::time::sleep(Duration::from_secs(10)).await;

    assert!(handler.front.is_following(user, &fans[3]).await.unwrap());
    let (u1, u2) = tokio::join!(
        handler.front.follow(user, &fans[1]),
        handler.front.follow(user, &fans[1])
    );
    assert!(u1.is_err() ^ u2.is_err()); // Exactly one follow succeeded.

    Ok(())
}

fn wrap_key_list(name: &str, key: &str) -> String {
    return format!("{}::{}|;|;{}", name, "KEY_LIST_LOG", key);
}

// #[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_post_gc() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 5),
        SetupConfig {
            backs: 3,
            keepers: 5,
        },
    )
    .await?;
    let addrs: Vec<String> = handler.total_config.backs.clone();
    println!("{:?}", addrs);

    let mut back_idx_to_kill =
        common_util::hash_name(format!("{}::{}", "USERS", "dziper")) as usize % 10;

    handler.front.sign_up("dziper").await?;
    for i in 0..100 {
        handler.front.post("dziper", &i.to_string(), 0).await?;
    }
    handler.kill_backend(back_idx_to_kill).await;
    let t = handler.front.tribs("dziper").await?;
    for (i, t) in t.iter().enumerate() {
        assert_eq!(i.to_string(), t.message);
    }

    for i in 100..500 {
        handler.front.post("dziper", &i.to_string(), 0).await?;
    }
    let t = handler.front.tribs("dziper").await?;
    for (i, t) in t.iter().enumerate() {
        assert_eq!((i + 400).to_string(), t.message);
    }

    handler.spawn_backend(back_idx_to_kill).await;
    tokio::time::sleep(Duration::from_secs(30)).await;

    let s = handler.get_back(back_idx_to_kill).unwrap().1;
    let p = s
        .inner
        .list_get(&wrap_key_list("dziper", "posts"))
        .await
        .unwrap()
        .0;
    assert!(p.len() < 300);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_double_replication_list() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 5),
        SetupConfig {
            backs: 3,
            keepers: 5,
        },
    )
    .await?;

    let client0 = handler.bins_client.bin("#").await?;
    client0
        .list_append(&KeyValue {
            key: String::from("Client0"),
            value: String::from("Data #"),
        })
        .await?;

    let client1 = handler.bins_client.bin("m").await?;
    client1
        .list_append(&KeyValue {
            key: String::from("Client1"),
            value: String::from("Data M"),
        })
        .await?;

    let client2 = handler.bins_client.bin("b").await?;
    client2
        .list_append(&KeyValue {
            key: String::from("Client2"),
            value: String::from("Data B"),
        })
        .await?;

    // let client3 = handler.bins_client.bin("a").await?;
    // client3.set(&KeyValue { key: String::from("Client3"), value: String::from("Data A") }).await?;

    log::info!(
        "Addrs {} {} {}",
        handler.backs[0].addr,
        handler.backs[1].addr,
        handler.backs[2].addr
    );
    let s0 = handler.stores[0].clone();

    log::info!(
        "Keys s0 {:?}",
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
    );

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_list("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.stores[1].clone();
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_list("b", "Client2"))
        .await?
        .0
        .is_empty());

    let s2 = handler.stores[2].clone();
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_list("#", "Client0"))
        .await?
        .0
        .is_empty());

    handler.kill_backend(1).await;
    handler.kill_keeper(1).await; // kill backend immediately and hope the keepers didnt have time to sync
    time::sleep(Duration::from_secs(10)).await; // may need to increase

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );

    assert_eq!(
        s0.inner
            .list_get(&wrap_key_list("m", "Client1"))
            .await?
            .0
            .len(),
        1
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    // assert_eq!(
    //     unwrap_data(s0.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[1].as_str()),
    //     "Data M"
    // );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    assert_eq!(
        s2.inner
            .list_get(&wrap_key_list("#", "Client0"))
            .await?
            .0
            .len(),
        1
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    // assert_eq!(
    //     unwrap_data(s2.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[1].as_str()),
    //     "Data #"
    // );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    handler.spawn_backend(1).await;
    time::sleep(Duration::from_secs(10)).await; // may need to increase

    //   removal
    let s0 = handler.get_back(0).unwrap().1;
    assert_eq!(
        s0.inner
            .list_keys(&Pattern {
                prefix: "".to_string(),
                suffix: "".to_string()
            })
            .await
            .unwrap()
            .0
            .len(),
        2
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_list("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.get_back(1).unwrap().1;
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_list("b", "Client2"))
        .await?
        .0
        .is_empty());
    assert_eq!(
        s1.inner
            .list_keys(&Pattern {
                prefix: "".to_string(),
                suffix: "".to_string()
            })
            .await
            .unwrap()
            .0
            .len(),
        2
    );
    let str_to_check = s1
        .inner
        .list_keys(&Pattern {
            prefix: "".to_string(),
            suffix: "".to_string(),
        })
        .await
        .unwrap()
        .0[0]
        .clone();
    assert!(
        str_to_check == wrap_key_list("m", "Client1")
            || str_to_check == wrap_key_list("#", "Client0")
    );

    let str_to_check2 = s1
        .inner
        .list_keys(&Pattern {
            prefix: "".to_string(),
            suffix: "".to_string(),
        })
        .await
        .unwrap()
        .0[1]
        .clone();
    assert!(
        str_to_check2 == wrap_key_list("m", "Client1")
            || str_to_check2 == wrap_key_list("#", "Client0")
    );

    let s2 = handler.get_back(2).unwrap().1;
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_list("#", "Client0"))
        .await?
        .0
        .is_empty());

    Ok(())
}

// Verify that data is replicated correctly when a primary and a backup dies
// It also is interleaved with the death of a corresponding keeper
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_test_2b_ded_1k_ded_1b_spawn() -> TribResult<()> {
    let mut handler = setup_with(
        small_config(10, 5),
        SetupConfig {
            backs: 5,
            keepers: 5,
        },
    )
    .await?;

    let client0 = handler.bins_client.bin("#").await?;
    client0
        .list_append(&KeyValue {
            key: String::from("Client0"),
            value: String::from("Data #"),
        })
        .await?;

    let client1 = handler.bins_client.bin("m").await?;
    client1
        .list_append(&KeyValue {
            key: String::from("Client1"),
            value: String::from("Data M"),
        })
        .await?;

    let client2 = handler.bins_client.bin("b").await?;
    client2
        .list_append(&KeyValue {
            key: String::from("Client2"),
            value: String::from("Data B"),
        })
        .await?;

    log::info!(
        "Addrs {} {} {}",
        handler.backs[0].addr,
        handler.backs[1].addr,
        handler.backs[2].addr
    );
    let s0 = handler.stores[0].clone();

    log::info!(
        "Keys s0 {:?}",
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
    );

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert!(s0
        .inner
        .list_get(&wrap_key_list("b", "Client2"))
        .await?
        .0
        .is_empty());
    assert!(s0
        .inner
        .list_get(&wrap_key_list("m", "Client1"))
        .await?
        .0
        .is_empty());

    let s1 = handler.stores[1].clone();
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s1.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert!(s1
        .inner
        .list_get(&wrap_key_list("b", "Client2"))
        .await?
        .0
        .is_empty());

    let s2 = handler.stores[2].clone();
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s2
        .inner
        .list_get(&wrap_key_list("#", "Client0"))
        .await?
        .0
        .is_empty());
    let s3 = handler.stores[3].clone();
    assert_eq!(
        unwrap_data(s3.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );
    assert!(s3
        .inner
        .list_get(&wrap_key_list("#", "Client0"))
        .await?
        .0
        .is_empty());
    assert!(s3
        .inner
        .list_get(&wrap_key_list("m", "Client1"))
        .await?
        .0
        .is_empty());
    let s4 = handler.stores[4].clone();
    assert_eq!(
        s4.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
        .len(),
        0
    );

    handler.kill_backend(1).await;
    handler.kill_keeper(1).await; // kill backend immediately and hope the keepers didnt have time to sync
    time::sleep(Duration::from_secs(30)).await;

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );

    // must only have one key for #
    assert_eq!(
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
        .len(),
        1
    );

    assert_eq!(
        unwrap_data(s2.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        s2.inner
            .list_get(&wrap_key_list("#", "Client0"))
            .await?
            .0
            .len(),
        1
    );
    assert_eq!(
        s2.inner
            .list_get(&wrap_key_list("m", "Client1"))
            .await?
            .0
            .len(),
        1
    );
    assert_eq!(
        s2.inner
            .list_get(&wrap_key_list("b", "Client2"))
            .await?
            .0
            .len(),
        1
    ); // only one copy since keeper 1 was killed, just keeper 2 performed the data movement

    assert_eq!(
        s3.inner
            .list_get(&wrap_key_list("m", "Client1"))
            .await?
            .0
            .len(),
        1
    ); // 1 keeper performed the operation for this backend
    assert_eq!(
        unwrap_data(s3.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[0].as_str()),
        "Data M"
    );
    assert_eq!(
        unwrap_data(s3.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[0].as_str()),
        "Data B"
    );

    assert_eq!(
        s4.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
        .len(),
        0
    ); // backend 4 is still not responsible for anything

    // make a call from client 0 and ensure that it lands on backend 0 only once
    {
        assert_eq!(handler.stores.len(), 4);
        let client0 = handler.bins_client.bin("#").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_2 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[2].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[3].get_stats().list_get;
        let resp_vec = client0.list_get("Client0").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data #");
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0 + 1);
        assert_eq!(handler.stores[1].get_stats().list_get, prev_num_calls_2);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_3);
        assert_eq!(handler.stores[3].get_stats().list_get, prev_num_calls_4);
    }

    // make a call from client 1 and ensure that it lands on b2 exactly once (since b1 is dead)
    {
        assert_eq!(handler.stores.len(), 4);
        let client1 = handler.bins_client.bin("m").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_2 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[2].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[3].get_stats().list_get;
        let resp_vec = client1.list_get("Client1").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data M");
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0);
        assert_eq!(handler.stores[1].get_stats().list_get, prev_num_calls_2 + 1);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_3);
        assert_eq!(handler.stores[3].get_stats().list_get, prev_num_calls_4);
    }

    // make a call from client 2 and ensure that it lands on b2 exactly once (normal operation)
    {
        assert_eq!(handler.stores.len(), 4);
        let client2 = handler.bins_client.bin("b").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_2 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[2].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[3].get_stats().list_get;
        let resp_vec = client2.list_get("Client2").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data B");
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0);
        assert_eq!(handler.stores[1].get_stats().list_get, prev_num_calls_2 + 1);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_3);
        assert_eq!(handler.stores[3].get_stats().list_get, prev_num_calls_4);
    }

    //now kill backend 2 -- 2 keepers are responsible for this backend
    handler.kill_backend(2).await;
    time::sleep(Duration::from_secs(25)).await; // might have to increase this

    assert_eq!(
        unwrap_data(s0.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    ); // k0 unchanged

    // must only have one key for #
    assert_eq!(
        s0.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
        .len(),
        1
    );

    assert_eq!(
        s3.inner
            .list_get(&wrap_key_list("#", "Client0"))
            .await?
            .0
            .len(),
        2
    );
    assert_eq!(
        unwrap_data(s3.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[0].as_str()),
        "Data #"
    );
    assert_eq!(
        unwrap_data(s3.inner.list_get(&wrap_key_list("#", "Client0")).await?.0[1].as_str()),
        "Data #"
    );

    assert_eq!(
        s3.inner
            .list_get(&wrap_key_list("m", "Client1"))
            .await?
            .0
            .len(),
        1
    );
    assert_eq!(
        s3.inner
            .list_get(&wrap_key_list("b", "Client2"))
            .await?
            .0
            .len(),
        1
    ); // only one copy since keepers did not move this data - it already existed

    assert_eq!(
        s4.inner
            .list_get(&wrap_key_list("m", "Client1"))
            .await?
            .0
            .len(),
        2
    ); // 1 keeper performed the operation for this backend
    assert_eq!(
        unwrap_data(s4.inner.list_get(&wrap_key_list("m", "Client1")).await?.0[1].as_str()),
        "Data M"
    );
    assert_eq!(
        s4.inner
            .list_get(&wrap_key_list("b", "Client2"))
            .await?
            .0
            .len(),
        2
    );
    assert_eq!(
        unwrap_data(s4.inner.list_get(&wrap_key_list("b", "Client2")).await?.0[1].as_str()),
        "Data B"
    ); // two keepers moved this data here

    assert_eq!(
        s4.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
        .len(),
        2
    ); // backend 4 has 2 keys now

    assert_eq!(
        s3.list_keys(&Pattern {
            prefix: String::from(""),
            suffix: String::from("")
        })
        .await
        .unwrap()
        .0
        .len(),
        3
    ); // backend 3 has 3 keys now

    // make a call from client 0 and ensure that it lands on backend 0 only once
    {
        assert_eq!(handler.stores.len(), 3);
        let client0 = handler.bins_client.bin("#").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[2].get_stats().list_get;
        let resp_vec = client0.list_get("Client0").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data #");
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0 + 1);
        assert_eq!(handler.stores[1].get_stats().list_get, prev_num_calls_3);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_4);
    }

    // make a call from client 1 and ensure that it lands on b3 exactly once (since b1 is dead)
    {
        assert_eq!(handler.stores.len(), 3);
        let client1 = handler.bins_client.bin("m").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[2].get_stats().list_get;
        let resp_vec = client1.list_get("Client1").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data M");
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0);
        assert_eq!(handler.stores[1].get_stats().list_get, prev_num_calls_3 + 1);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_4);
    }

    // make a call from client 2 and ensure that it lands on b3 exactly once (normal operation)
    {
        assert_eq!(handler.stores.len(), 3);
        let client2 = handler.bins_client.bin("b").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[2].get_stats().list_get;
        let resp_vec = client2.list_get("Client2").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data B");
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0);
        assert_eq!(handler.stores[1].get_stats().list_get, prev_num_calls_3 + 1);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_4);
    }

    //test passes till this point

    // MUST TEST THIS PART OF THE CODE BY MANUALLY SLOWING DOWN THE KEEPER
    // add sleep at line 205 in keeper.rs
    // spawn backend 2 up again, and ensure that the request lands in the right
    // backend (primary) when the keeper is in "joining" state
    assert!(handler.spawn_backend(2).await);
    assert!(handler.spawn_keeper(1).await);
    {
        // ***assuming the backend is in "joining" state***
        assert_eq!(handler.stores.len(), 4);
        let client2 = handler.bins_client.bin("b").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[2].get_stats().list_get;
        let prev_num_calls_2 = handler.stores[3].get_stats().list_get;
        let resp_vec = client2.list_get("Client2").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data B"); // got the right data
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0);

        let stat2 = handler.stores[3].get_stats().list_get;
        let stat3 = handler.stores[1].get_stats().list_get;
        // ensure that the request went to primary not "joining"
        assert_eq!(stat2, prev_num_calls_2);
        assert_eq!(stat3, prev_num_calls_3 + 1);

        // could be safe and do the below check (works even when race condition isnt hit)
        // ensure only one of the two backends are contacted
        // if !(stat2 == (prev_num_calls_2 + 1) && stat3 == (prev_num_calls_3)
        //     || stat2 == (prev_num_calls_2) && stat3 == (prev_num_calls_3 + 1))
        // {
        //     assert!(false);
        // }
        log::info!(
            "calls to b2: {} b3:{}",
            stat2 - prev_num_calls_2,
            stat3 - prev_num_calls_3
        );
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_4);
    }
    // then wait for sync and ensure that the requests go to the new backend
    time::sleep(Duration::from_secs(15)).await;
    {
        // ***assuming the backend is in "ready" state***
        assert_eq!(handler.stores.len(), 4);
        let client2 = handler.bins_client.bin("b").await?;
        let prev_num_calls_0 = handler.stores[0].get_stats().list_get;
        let prev_num_calls_3 = handler.stores[1].get_stats().list_get;
        let prev_num_calls_4 = handler.stores[2].get_stats().list_get;
        let prev_num_calls_2 = handler.stores[3].get_stats().list_get;
        let resp_vec = client2.list_get("Client2").await.unwrap().0;
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0], "Data B");
        let stat2 = handler.stores[3].get_stats().list_get;
        let stat3 = handler.stores[1].get_stats().list_get;
        log::info!(
            "calls to b2: {} b3:{}",
            stat2 - prev_num_calls_2,
            stat3 - prev_num_calls_3
        );
        assert_eq!(handler.stores[0].get_stats().list_get, prev_num_calls_0);
        // the call went to the ready backend - new primary
        assert_eq!(stat2, prev_num_calls_2 + 1);
        assert_eq!(stat3, prev_num_calls_3);
        assert_eq!(handler.stores[2].get_stats().list_get, prev_num_calls_4);
    }

    Ok(())
}
