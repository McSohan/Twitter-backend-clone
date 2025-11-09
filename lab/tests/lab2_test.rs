use std::{
    sync::{
        atomic::{AtomicU64, Ordering::SeqCst},
        mpsc::Receiver,
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use lab::{lab1, lab2};
use log::LevelFilter;
use env_logger::Builder;
use std::time::SystemTime;
use std::io::Write;
use std::time::UNIX_EPOCH;
use tokio::{task::{JoinHandle, JoinSet}, time};
use tribbler::{
    addr, config::Config, err::{TribResult, TribblerError}, storage::{BinStorage, KeyList, KeyString, KeyValue, MemStorage, Pattern, Storage}, trib::{self, Server, Trib, MAX_FOLLOWING, MAX_TRIB_FETCH}
};

const BACK_ADDRS: [&str; 5] = [
    "127.0.0.1:30002",
    "127.0.0.1:30003",
    "127.0.0.1:30004",
    "127.0.0.1:30005",
    "127.0.0.1:30006",
];
const KEEPER_ADDRS: [&str; 1] = ["127.0.0.1:30001"];
fn test_config() -> Config {
    Config {
        backs: Vec::from_iter(BACK_ADDRS.iter().map(|x| String::from(*x))),
        keepers: Vec::from_iter(KEEPER_ADDRS.iter().map(|x| String::from(*x))),
    }
}

struct BackHandler {
    shutdown: tokio::sync::mpsc::Sender<()>,
    ready: Receiver<bool>,
    proc: JoinHandle<TribResult<()>>,
    addr: String,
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
        }
    }
}

struct KeeperHandler {
    shutdown: tokio::sync::mpsc::Sender<()>,
    ready: Receiver<bool>,
    proc: JoinHandle<TribResult<()>>,
    addr: String,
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
        })
    }
}

struct SystemHandler {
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

async fn setup_with(cfg: SetupConfig) -> TribResult<SystemHandler> {
    // might already be initialized, try anyways
    configure_logging();
    let config = test_config();
    let mut stores = vec![];
    // // let _ = env_logger::builder()
    //     .is_test(true)
    //     .filter_level(LevelFilter::Info)
    //     .try_init();
    let mut bh = vec![];
    for (idx, _) in config.backs.iter().take(cfg.backs).enumerate() {
        let store = Arc::new(TracingStorage::new(MemStorage::default()));
        let wrapper = StorageWrapper::new(store.clone());
        bh.push(BackHandler::new(&config, idx, Box::new(wrapper)).await);
        stores.push(store.clone());
    }
    println!("Creating Keepers");
    let mut kh = vec![];
    for (idx, _) in config.keepers.iter().take(cfg.keepers).enumerate() {
        kh.push(KeeperHandler::new(&config, idx).await?)
    }
    println!("Creating BinStorage");
    let bins_client = lab2::new_bin_client(config.backs.clone()).await?;
    println!("Creating Front");
    let front = lab2::new_front(bins_client).await?;
    println!("Creating Second Storage");
    let bins_client = lab2::new_bin_client(config.backs.clone()).await?;
    println!("Done");
    // give the keeper and client time to synchronize
    let _ = tokio::time::sleep(Duration::from_millis(2000)).await;
    Ok(SystemHandler {
        backs: bh,
        keepers: kh,
        stores,
        bins_client,
        front,
    })
}
async fn setup() -> TribResult<SystemHandler> {
    let tc = test_config();
    setup_with(SetupConfig {
        backs: tc.backs.len(),
        keepers: tc.keepers.len(),
    })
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
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis(),
            record.level(),
            record.args()
        )
    })
    .filter(None, LevelFilter::Info)
    .try_init();
}


// verifies that ready/shutdown signals are handled properly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_signals() -> TribResult<()> {
    let handler = setup().await?;
    for b in handler.backs.iter() {
        if let Err(_) = b.ready.recv_timeout(Duration::from_millis(500)) {
            panic!("Failed to wait for ready on back {}", b.addr);
        }
    }

    for k in handler.keepers.iter() {
        if let Err(_) = k.ready.recv_timeout(Duration::from_millis(500)) {
            panic!("Failed to wait for ready on keeper {}", k.addr);
        }
    }

    for b in handler.backs.into_iter() {
        if let Err(_) = b.shutdown.send(()).await {
            panic!("failed to send shutdown signal to back {}", b.addr);
        }
        if let Err(e) = time::timeout(Duration::from_millis(2000), b.proc).await {
            panic!(
                "timed out waiting for backend {} to finish: {}",
                b.addr,
                e.to_string()
            )
        }
    }

    for k in handler.keepers.into_iter() {
        if let Err(_) = k.shutdown.send(()).await {
            panic!("failed to send shutdown signal to keeper {}", k.addr);
        }
        if let Err(e) = time::timeout(Duration::from_millis(2000), k.proc).await {
            panic!(
                "timed out waiting for keeper {} to finish: {}",
                k.addr,
                e.to_string()
            )
        }
    }

    Ok(())
}

// TODO: Need to test proper escaping with keys with | and :
// verifies a basic get-set-get operation works on a single bin
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_get_set() -> TribResult<()> {
    let handler = setup().await?;
    let cl = handler.client().bin("test").await?;
    assert_eq!(None, cl.get("test").await?);
    assert_eq!(true, cl.set(&kv("test", "hello")).await?);
    assert_eq!(Some(String::from("hello")), cl.get("test").await?);
    Ok(())
}

// verifies that you can use multiple bins which give distinct results for
// methods in the KeyString trait
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_multi_bin_values() -> TribResult<()> {
    let handler = setup().await?;
    let cl = handler.client().bin("test").await?;
    assert_eq!(None, cl.get("test").await?);
    assert_eq!(true, cl.set(&kv("test", "hello")).await?);
    assert_eq!(Some(String::from("hello")), cl.get("test").await?);
    let cl = handler.client().bin("other-test-bin").await?;
    assert_eq!(None, cl.get("test").await?);
    assert_eq!(true, cl.set(&kv("test", "hello")).await?);
    assert_eq!(Some(String::from("hello")), cl.get("test").await?);
    Ok(())
}

// verifies that duplicate signup fails,
// upto 20 signups return corresponding users (no duplicates)
// post 20 signups, 20 users are returned in alphabetical order
// also verifies that duplicate users are removed

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_signups_greater_than20() -> TribResult<()> {
    let handler = setup().await?;
    let frontend = handler.new_front().await?;
    assert_eq!((), frontend.sign_up("sohan99").await?);
    let r = frontend.sign_up("sohan99").await;
    assert!(r.is_err());
    let cl = handler.client().bin("META").await?;
    assert_eq!(1, cl.list_get("USERS").await?.0.len());
    assert_eq!(
        true,
        cl.list_append(&KeyValue {
            key: "USERS".to_string(),
            value: "sohan99".to_string()
        })
        .await?
    );
    assert_eq!(
        true,
        cl.list_append(&KeyValue {
            key: "USERS".to_string(),
            value: "sohan99".to_string()
        })
        .await?
    );
    assert_eq!(3, cl.list_get("USERS").await?.0.len());
    let users = frontend.list_users().await?;
    assert_eq!(1, users.len());
    for i in 1..19 {
        let mut s = "sohan".to_owned();
        s.push_str(&i.to_string());
        assert_eq!((), frontend.sign_up(&s).await?);
    }
    let mut users = frontend.list_users().await?;
    assert_eq!(19, users.len());
    let users_copy = users.clone();
    users.sort();
    users.dedup();
    assert_eq!(users_copy, users);
    assert_eq!((), frontend.sign_up("sohan20").await?);
    assert_eq!(20, frontend.list_users().await?.len());
    // more than 20 signups
    for i in 21..30 {
        let mut s = "sohan".to_owned();
        s.push_str(&i.to_string());
        assert_eq!((), frontend.sign_up(&s).await?);
    }
    let mut users = frontend.list_users().await?;
    assert_eq!(20, users.len());
    let users_copy = users.clone();
    users.sort();
    users.dedup();
    assert_eq!(users_copy, users);
    return Ok(());
}

// verifies trib cleanup when tribs() is called
#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_tribble_cleanup_for_one_user() -> TribResult<()> {
    let handler = setup().await?;
    let frontend = handler.new_front().await?;
    assert_eq!((), frontend.sign_up("testuser").await?);
    for i in 1..200 {
        assert_eq!((), frontend.post("testuser", "some spam", 0).await?);
    }
    let mut username = String::from("USERS::");
    username.push_str("testuser");
    let cl = handler.client().bin(&username.as_str()).await?;
    assert_eq!(199, cl.list_get("TRIBS").await?.0.len());
    assert_eq!(100, frontend.tribs("testuser").await?.len());
    assert_eq!(100, cl.list_get("TRIBS").await?.0.len());
    Ok(())
}

#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_follow_log_cleanup() -> TribResult<()> {
    let handler = setup().await?;
    let frontend = handler.new_front().await?;
    assert_eq!((), frontend.sign_up("testuser").await?);
    assert_eq!((), frontend.sign_up("testuser2").await?);
    assert_eq!((), frontend.sign_up("testuser3").await?);
    assert_eq!((), frontend.sign_up("testuser4").await?);
    assert_eq!((), frontend.sign_up("testuser5").await?);
    assert_eq!((), frontend.follow("testuser", "testuser2").await?);
    let mut username = String::from("USERS::");
    username.push_str("testuser");
    let cl = handler.client().bin(&username.as_str()).await?;
    assert_eq!(1, cl.list_get("FOLLOWLOG").await?.0.len());
    for i in 1..200 {
        let r = frontend.follow("testuser", "testuser2").await;
        assert!(r.is_err());
    }
    assert_eq!(1, cl.list_get("FOLLOWLOG").await?.0.len());
    assert_eq!((), frontend.unfollow("testuser", "testuser2").await?);
    assert_eq!(false, frontend.is_following("testuser", "testuser2").await?);
    assert_eq!(2, cl.list_get("FOLLOWLOG").await?.0.len());
    assert_eq!((), frontend.follow("testuser", "testuser3").await?);
    assert_eq!((), frontend.follow("testuser", "testuser4").await?);
    assert_eq!(3, cl.list_get("FOLLOWLOG").await?.0.len());
    assert_eq!((), frontend.unfollow("testuser", "testuser3").await?);
    assert_eq!(4, cl.list_get("FOLLOWLOG").await?.0.len());
    assert_eq!((), frontend.follow("testuser", "testuser5").await?);
    assert_eq!(4, cl.list_get("FOLLOWLOG").await?.0.len());

    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_clock() -> TribResult<()> {
    let handler = setup().await?;
    let cl = handler.client().bin("test").await?;
    let c1 = cl.clock(0).await?;
    let c2 = cl.clock(0).await?;
    let c3 = cl.clock(0).await?;

    assert!(c1 < c2);
    assert!(c2 < c3);
    Ok(())
}

// verifies that you can use multiple bins which give distinct results for
// methods in the KeyString trait
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_basic() -> TribResult<()> {
    let handler = setup().await?;
    let front = handler.front;

    assert_eq!((), front.sign_up("dziper").await?);
    assert_eq!((), front.post("dziper", "what's up", 0).await?);
    assert_eq!((), front.post("dziper", "hi", 0).await?);

    assert_eq!((), front.sign_up("dziper2").await?);
    assert_eq!((), front.post("dziper2", "hello", 0).await?);

    assert!(front.sign_up("dziper").await.is_err());

    assert_eq!((), front.follow("dziper", "dziper2").await?);
    assert!(front.follow("dziper", "dziper2").await.is_err());
    assert_eq!((), front.unfollow("dziper", "dziper2").await?);
    assert!(front.unfollow("dziper", "dziper2").await.is_err());
    
    let dzipertr= front.tribs("dziper").await?;
    assert_eq!(2, dzipertr.len());
    assert_ne!(dzipertr[0].clock, dzipertr[1].clock);

    assert!(front.home("dziper").await?.len() == 2);
    assert!(front.follow("dziper", "dziper2").await.is_ok());
    assert!(front.home("dziper").await?.len() == 3);

    Ok(())
}

#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_gc() -> TribResult<()> {
    let handler = setup().await?;
    let front = handler.front;

    front.sign_up("dziper").await?;
    for i in 0..MAX_TRIB_FETCH {
        assert!(front.post("dziper", format!("{}", i).as_str(), 0).await.is_ok());
    }

    for i in MAX_TRIB_FETCH..MAX_TRIB_FETCH + 40 {
        assert!(front.post("dziper", format!("{}", i).as_str(), 0).await.is_ok());

        let bin = handler.bins_client.bin(&format!("{}::{}", "users", "dziper")).await?;
        let posts = bin.list_get("post").await?.0;

        assert_eq!(posts.len(), MAX_TRIB_FETCH + 1);
        let tribs = front.tribs("dziper").await?;
        assert_eq!(tribs.len(), MAX_TRIB_FETCH);
        // Trib GC
        let posts = bin.list_get("post").await?.0;
        assert_eq!(posts.len(), MAX_TRIB_FETCH);
    }

    let tribs = front.tribs("dziper").await?;
    for (idx, t) in tribs.into_iter().enumerate() {
        let i: usize = t.message.parse().unwrap();
        assert_eq!(idx + 40, i);    // The last 40 should have been deleted, we should see 100 elements 40,41,..139
    }

    Ok(())
}

async fn create_fans(addrs: &Vec<String>, user: String, count: usize, follow: bool, signup: bool) -> Vec<String> {
    assert!(count % 10 == 0);
    let fans: Vec<String> = (0..count).into_iter().map(|i| format!("fan{}", i)).collect();

    let mut set: JoinSet<TribResult<String>> = JoinSet::new();
    
    for j in 0..(count/10) {
        let these_fans = &fans[j*10..(j+1)*10];
        for f in these_fans {
            let fclone = f.clone();
            let addr_clone = addrs.clone();
            let user_clone = user.clone();
            set.spawn( async move {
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
                _ => panic!("Join Error")
            };
            assert!(req.unwrap().is_ok());
        }
    }

    fans

}

#[ignore]   // THIS CAUSES OTHER TESTS TO FAIL!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_max_followers() -> TribResult<()> {
    let handler = setup().await?;
    let addrs: Vec<String> = handler.backs.iter().map(|b| b.addr.clone()).collect();
    println!("{:?}", addrs);
    let front = handler.front;

    let num_followers = MAX_FOLLOWING;
    let user = "dziper";
    front.sign_up(user).await?;
    
    let fans = create_fans(&addrs, user.to_string(), num_followers, true, true).await;

    front.sign_up("toomany").await?;
    assert!(front.follow("dziper", "toomany").await.is_err());

    front.unfollow("dziper", &fans[5]).await?;
    assert!(front.follow("dziper", "toomany").await.is_ok());

    Ok(())
}


#[ignore]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_test_follow_gc() -> TribResult<()> {
    let handler = setup().await?;
    let addrs: Vec<String> = handler.backs.iter().map(|b| b.addr.clone()).collect();
    println!("{:?}", addrs);
    let front = handler.front;

    let num_followers = 500;
    let user = "dziper";
    front.sign_up(user).await?;
    
    let _ = create_fans(&addrs, user.to_string(), num_followers, true, true).await;

    let bin = handler.bins_client.bin(&format!("{}::{}", "users", "dziper")).await?;
    let follow_log = bin.list_get("follow").await?.0;
    assert_eq!(follow_log.len(), num_followers);
    assert_eq!(front.following(user).await?.len(), num_followers);

    let _ = create_fans(&addrs, user.to_string(), 100, false, false).await;  // 100 people unfollow
    let follow_log = bin.list_get("follow").await?.0;
    assert_eq!(follow_log.len(), num_followers);
    assert_eq!(front.following(user).await?.len(), num_followers - 100);

    let _ = create_fans(&addrs, user.to_string(), 100, true, false).await;  // 100 people refollow
    let follow_log = bin.list_get("follow").await?.0;
    assert_eq!(follow_log.len(), num_followers);  // Verify GC worked, otherwise we would see numfollowers + 200
    assert_eq!(front.following(user).await?.len(), num_followers);

    Ok(())
}