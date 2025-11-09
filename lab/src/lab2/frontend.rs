use std::{
    cmp::Ordering,
    sync::{Arc, RwLock},
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use rand::random;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::task::JoinSet;
use tribbler::{
    err::{TribResult, TribblerError},
    storage::{BinStorage, KeyValue, Storage},
    trib::{
        is_valid_username, Server, Trib, MAX_FOLLOWING, MAX_TRIB_FETCH, MAX_TRIB_LEN, MIN_LIST_USER,
    },
};

pub struct Frontend {
    bin_storage: Box<dyn BinStorage>,
    user_cache: Arc<RwLock<Vec<String>>>,
}

const META: &str = "META";
const USERS: &str = "USERS"; // Need to have the bins be users::alice::post instead of alice::post!!! Potential for collision with a user with name "meta"
const POST: &str = "post";
const FOLLOW: &str = "follow";

impl Frontend {
    pub fn new(bin_storage: Box<dyn BinStorage>) -> Self {
        Frontend {
            bin_storage,
            user_cache: Arc::new(RwLock::new(vec![])),
        }
    }
    // Check if the user exists/doesn't exist, and update the users cache if necessary
    async fn check_user(&self, user: &str, exists: bool) -> TribResult<bool> {
        {
            let cache = self.user_cache.read().unwrap();
            if cache.contains(&user.to_string()) && exists {
                // We are querying for existence, and the user is in the cache. They definitely exist.
                return Ok(true);
            }
            // Release cache lock
        }
        // Need to update cache
        let bin = self.bin_storage.bin(META).await?;
        let users = bin.list_get(USERS).await?;
        let user_exists = users.0.contains(&user.to_string());

        let mut cache = self.user_cache.write().unwrap();
        *cache = users.0; // Update the cache
        cache.sort();
        cache.dedup();

        Ok(exists == user_exists) // True if exists == user_exists
    }

    pub async fn get_user_bin(&self, user: &str) -> TribResult<Box<dyn Storage>> {
        // TODO: Not sure if we want the :: ? Its gonna get escaped so kinda weird idk
        self.bin_storage.bin(&format!("{}::{}", USERS, user)).await
    }

    async fn get_follow_log(bin: &Box<dyn Storage>) -> TribResult<Vec<Follow>> {
        Ok(bin
            .list_get(FOLLOW)
            .await?
            .0
            .into_iter()
            .map(|f| serde_json::from_str(&f).unwrap())
            .collect())
    }

    async fn get_and_analyze_follows(
        bin: &Box<dyn Storage>,
        whom: &str,
        follow: bool,
    ) -> TribResult<FollowAnalysisData> {
        let follow_log = Frontend::get_follow_log(bin).await?;

        Ok(Follow::analyze_followers(follow_log, whom, follow))
    }

    async fn follow_helper(&self, who: &str, whom: &str, follow: bool) -> TribResult<()> {
        if who == whom {
            return Err(Box::new(TribblerError::WhoWhom(who.to_string())));
        }
        if !(self.check_user(who, true).await?) {
            return Err(Box::new(TribblerError::UserDoesNotExist(who.to_string())));
        }
        if !(self.check_user(whom, true).await?) {
            return Err(Box::new(TribblerError::UserDoesNotExist(whom.to_string())));
        }

        let bin = self.get_user_bin(who).await?;

        // Preconstructing the error so we can use it easily in 2 places, this call may not actually be an error.
        let already_following_error: Result<(), Box<dyn std::error::Error + Send + Sync>> =
            match follow {
                true => Err(Box::new(TribblerError::AlreadyFollowing(
                    who.to_string(),
                    whom.to_string(),
                ))),
                false => Err(Box::new(TribblerError::AlreadyFollowing(
                    who.to_string(),
                    whom.to_string(),
                ))),
            };

        let analysis = Frontend::get_and_analyze_follows(&bin, whom, follow).await?;
        if analysis.last_id.is_some() {
            // The last follow/unfollow in the log for whom is a follow, so user already following them.
            return already_following_error;
        }
        if follow && analysis.current_follows.len() >= MAX_FOLLOWING {
            return Err(Box::new(TribblerError::FollowingTooMany));
        }

        // We have verified that who is not currently following whom, and there are not too many follows.
        // Now we can append a new Follow to the log
        let f = Follow {
            whom: whom.to_string(),
            follow: follow,
            req_id: random(),
        };
        let our_req_id = f.req_id;
        bin.list_append(&KeyValue {
            key: FOLLOW.to_string(),
            value: serde_json::to_string(&f).unwrap(),
        })
        .await?;

        // We have appended to the log
        // Now we need to verify we didn't loose race against another frontend!
        let analysis = Frontend::get_and_analyze_follows(&bin, whom, follow).await?;
        if let Some(id) = analysis.last_id {
            if id != our_req_id {
                return already_following_error;
            }
        }

        if analysis.log_size > analysis.current_follows.len() + analysis.unfollows.len() {
            // We have extra entries in the log, we can GC
            Frontend::garbage_collect_followers(Arc::from(bin), analysis).await?;
        }
        Ok(())
    }

    fn tribs_helper(posts: Vec<String>) -> (Vec<String>, Vec<Arc<Trib>>) {
        let len = posts.len();
        let split_index = len.saturating_sub(MAX_TRIB_FETCH);
        let (first, last) = posts.split_at(split_index);
        println!("Garbage {} Last {}", first.len(), last.len());

        (
            first.to_vec(),
            last.into_iter()
                .map(|t| serde_json::from_str(&t).unwrap())
                .map(Arc::new)
                .collect(),
        )
    }
}

/// A tribbler server object represents the front-end interface
/// that serves tribbler-related data.
#[async_trait]
impl Server for Frontend {
    /// Creates a user.
    ///
    /// - Returns error when the username is invalid;
    /// - Returns error when the user already exists.
    /// - Concurrent sign ups on the same user might both succeed with no error.
    async fn sign_up(&self, user: &str) -> TribResult<()> {
        if !is_valid_username(user) {
            return Err(Box::new(TribblerError::InvalidUsername(user.to_string())));
        }
        match self.check_user(user, true).await? {
            true => Err(Box::new(TribblerError::UsernameTaken(user.to_string()))),
            false => {
                let bin = self.bin_storage.bin(META).await?;
                let _ = bin
                    .list_append(&KeyValue {
                        key: String::from(USERS),
                        value: user.to_string(),
                    })
                    .await?;
                Ok(())
            }
        }
    }

    /// List 20 registered users.
    ///
    /// - When there are less than 20 users that signed up the service, all of
    /// them need to be listed.
    /// - When there are more than 20 users that signed up the service, an
    /// arbitrary set of at lest 20 of them needs to be listed.
    /// - The result should be sorted in alphabetical order.
    async fn list_users(&self) -> TribResult<Vec<String>> {
        log::info!("{:?}", self.user_cache.read().unwrap());
        if self.user_cache.read().unwrap().len() < MIN_LIST_USER {
            // Need to update the cache
            let bin = self.bin_storage.bin(META).await?;
            let users = bin.list_get(USERS).await?;
            let mut cache = self.user_cache.write().unwrap();
            *cache = users.0; // Update the cache
            cache.sort();
            cache.dedup();
        }
        let cache = self.user_cache.read().unwrap();
        let mut slice: Vec<String> = cache.iter().take(MIN_LIST_USER).cloned().collect();
        slice.sort(); // Sorts in-place, ascending (lexicographically)
        slice.dedup();
        Ok(slice)
    }

    /// Post a tribble. The clock is the maximum clock value this user has seen
    /// so far by reading tribbles or clock sync.
    ///
    /// - Returns error when who does not exist;
    /// - Returns error when post is too long.
    async fn post(&self, who: &str, post: &str, clock: u64) -> TribResult<()> {
        if post.len() > MAX_TRIB_LEN {
            return Err(Box::new(TribblerError::TribTooLong));
        }
        match self.check_user(who, true).await? {
            false => Err(Box::new(TribblerError::UserDoesNotExist(who.to_string()))),
            true => {
                let bin = self.get_user_bin(who).await?;
                let lclock = bin.clock(clock).await?;
                println!("{} Posting with clock {}", who, lclock);
                let tclock = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                let trib = Trib {
                    user: who.to_string(),
                    message: post.to_string(),
                    time: tclock,
                    clock: lclock,
                };
                bin.list_append(&KeyValue {
                    key: POST.to_string(),
                    value: serde_json::to_string(&trib).unwrap(),
                })
                .await?;

                if random::<u8>() % 20 == 0 {
                    let posts = bin.list_get(POST).await?.0;
                    let (garbage, tribs) = Frontend::tribs_helper(posts);
                    Frontend::garbage_collect_tribs(Arc::from(bin), garbage).await?;
                }

                Ok(())
            }
        }
    }

    /// List the tribs that a particular user posted.
    /// Returns error when user has not signed up.
    async fn tribs(&self, user: &str) -> TribResult<Vec<Arc<Trib>>> {
        match self.check_user(user, true).await? {
            false => Err(Box::new(TribblerError::UserDoesNotExist(user.to_string()))),
            true => {
                let bin = self.get_user_bin(user).await?;
                let posts = bin.list_get(POST).await?.0;

                let (garbage, tribs) = Frontend::tribs_helper(posts);
                Frontend::garbage_collect_tribs(Arc::from(bin), garbage).await?;
                Ok(tribs)
            }
        }
    }

    /// Follow someone's timeline.
    ///
    /// - Returns error when who == whom;
    /// - Returns error when who is already following whom;
    /// - Returns error when who is trying to following more than
    ///   [MAX_FOLLOWING] users.
    /// - Returns error when who or whom has not signed up.
    ///
    /// Concurrent follows might both succeed without error. The count of
    /// following users might exceed [MAX_FOLLOWING]=2000, if and only if the
    /// 2000'th user is generated by concurrent Follow() calls.
    async fn follow(&self, who: &str, whom: &str) -> TribResult<()> {
        self.follow_helper(who, whom, true).await
    }

    /// Unfollow someone's timeline.
    ///
    /// - Returns error when who == whom.
    /// - Returns error when who is not following whom;
    /// - Returns error when who or whom has not signed up.
    async fn unfollow(&self, who: &str, whom: &str) -> TribResult<()> {
        self.follow_helper(who, whom, false).await
    }

    /// Checks if `who` is following `whom`
    ///
    /// - Returns true when who following whom.
    /// - Returns error when who == whom.
    /// - Returns error when who or whom has not signed up.
    async fn is_following(&self, who: &str, whom: &str) -> TribResult<bool> {
        if who == whom {
            return Err(Box::new(TribblerError::WhoWhom(who.to_string())));
        }
        if !(self.check_user(who, true).await?) {
            return Err(Box::new(TribblerError::UserDoesNotExist(who.to_string())));
        }
        if !(self.check_user(whom, true).await?) {
            return Err(Box::new(TribblerError::UserDoesNotExist(whom.to_string())));
        }

        let bin = self.get_user_bin(who).await?;

        let analysis = Frontend::get_and_analyze_follows(&bin, whom, true).await?;

        Ok(analysis.last_id.is_some())
    }

    /// Gets the list of users `who` is following
    ///
    /// - Returns the list of following users.
    /// - Returns error when who has not signed up.
    ///
    /// The list may have more users more than [MAX_FOLLOWING]=2000,
    /// if and only if the 2000'th user is generate d by concurrent Follow()
    /// calls.
    async fn following(&self, who: &str) -> TribResult<Vec<String>> {
        if !(self.check_user(who, true).await?) {
            return Err(Box::new(TribblerError::UserDoesNotExist(who.to_string())));
        }

        let bin = self.get_user_bin(who).await?;

        let analysis = Frontend::get_and_analyze_follows(&bin, "", true).await?;
        Ok(analysis.to_followed_strs())
    }

    /// List the tribs of someone's following users (including himself).
    ///
    /// - Returns error when user has not signed up.
    async fn home(&self, user: &str) -> TribResult<Vec<Arc<Trib>>> {
        let mut followers = self.following(user).await?;
        followers.push(user.to_string());

        let mut bins: Vec<Arc<dyn Storage>> = vec![];
        for f in followers {
            let b = self.get_user_bin(&f).await?;
            bins.push(Arc::from(b));
        }

        let mut set: JoinSet<TribResult<Vec<OrderedTrib>>> = JoinSet::new();
        for b in bins {
            set.spawn(async move {
                let posts = b.list_get(POST).await?.0;
                let (garbage, tribs) = Frontend::tribs_helper(posts);
                if !garbage.is_empty() {
                    Frontend::garbage_collect_tribs(b, garbage).await?;
                }
                Ok(tribs.into_iter().map(|t| OrderedTrib { 0: t }).collect())
            });
        }
        let mut home = vec![];
        while let Some(tribs) = set.join_next().await {
            match tribs {
                Ok(Ok(mut vec)) => {
                    home.append(&mut vec);
                }
                _ => {
                    return Err(Box::new(TribblerError::Unknown(
                        "Failed to fetch tribs for home".to_string(),
                    )));
                }
            };
        }

        home.sort();
        println!("Total Home Tribs: {}", home.len());

        Ok(home.into_iter().take(MAX_TRIB_FETCH).map(|t| t.0).collect())
    }
}

impl Frontend {
    async fn garbage_collect_followers(
        bin: Arc<dyn Storage>,
        analysis: FollowAnalysisData,
    ) -> TribResult<()> {
        let mut set = JoinSet::new();
        for f in analysis.log {
            if !analysis.current_follows.contains(&f) && !analysis.unfollows.contains(&f) {
                let bin_clone = Arc::clone(&bin);
                set.spawn(async move {
                    bin_clone
                        .list_remove(&KeyValue {
                            key: FOLLOW.to_string(),
                            value: serde_json::to_string(&f).unwrap(),
                        })
                        .await
                        .unwrap_or(0)
                });
            }
        }

        let mut result: TribResult<()> = Ok(());
        let mut cleaned = 0;
        while let Some(handler) = set.join_next().await {
            match handler {
                Ok(val) => cleaned += val,
                Err(_) => {
                    result = Err(Box::new(TribblerError::Unknown(
                        "Follow Garbage Collection Failed".to_string(),
                    )));
                }
            };
        }
        println!("Follower GC: {}", cleaned);
        result
    }

    async fn garbage_collect_tribs(bin: Arc<dyn Storage>, garbage: Vec<String>) -> TribResult<()> {
        let mut set = JoinSet::new();
        for t in garbage {
            let bin_clone = Arc::clone(&bin);
            set.spawn(async move {
                println!("Removing {}", t);
                bin_clone
                    .list_remove(&KeyValue {
                        key: POST.to_string(),
                        value: t,
                    })
                    .await
                    .unwrap_or(0)
            });
        }

        let mut result: TribResult<()> = Ok(());
        let mut cleaned = 0;
        while let Some(handler) = set.join_next().await {
            match handler {
                Ok(val) => cleaned += val,
                Err(_) => {
                    result = Err(Box::new(TribblerError::Unknown(
                        "Trib Garbage Collection Failed".to_string(),
                    )));
                }
            };
        }
        println!("Trib GC: {}", cleaned);
        result
    }
}

struct OrderedTrib(Arc<Trib>);
impl Ord for OrderedTrib {
    fn cmp(&self, other: &Self) -> Ordering {
        let t1 = &self.0;
        let t2 = &other.0;

        let mut ord = t1.clock.cmp(&t2.clock);
        if ord == Ordering::Equal {
            ord = t1.time.cmp(&t2.time);
            if ord == Ordering::Equal {
                ord = t1.user.cmp(&t2.user);
                if ord == Ordering::Equal {
                    ord = t1.message.cmp(&t2.message);
                }
            }
        }
        return ord;
    }
}
impl PartialOrd for OrderedTrib {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Eq for OrderedTrib {}

impl PartialEq for OrderedTrib {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct Follow {
    whom: String,
    follow: bool,
    req_id: u64,
}
impl Follow {
    fn analyze_followers(
        follows: Vec<Follow>,
        whom: &str, // Pass in "" to ignore
        follow: bool,
    ) -> FollowAnalysisData {
        // Option<u64> : The req_id of the most recent *valid* follow/unfollow matching whom and follow
        // Vec<Follow> : The list of the last follows that are have succeeded and are followed
        // Vec<Follow> : The list of the last UNfollows that are have succeeded

        let log_size = follows.len();
        let mut map: HashMap<String, Follow> = HashMap::new();
        for (_, f) in follows.iter().enumerate() {
            if let Some(e) = map.get(&f.whom.to_string()) {
                if e.follow != f.follow {
                    // There's a new VALID follow/unfollow for whom
                    map.insert(f.whom.clone(), f.clone());
                }
            } else {
                // This is the first follow/unfollow for whom
                map.insert(f.whom.clone(), f.clone());
            }
        }

        let mut last_id = None;
        if !whom.is_empty() {
            if let Some(last_request) = map.get(whom) {
                if last_request.follow == follow {
                    last_id = Some(last_request.req_id);
                }
            }
        }

        let succeeded_unfollow_requests = map
            .iter()
            .filter(|f| !f.1.follow)
            .map(|f| f.1.clone())
            .collect();

        let current_followed_users = map
            .into_iter()
            .filter(|f| f.1.follow)
            .map(|f| f.1)
            .collect();

        FollowAnalysisData {
            log: follows,
            log_size: log_size,
            last_id: last_id,
            current_follows: current_followed_users,
            unfollows: succeeded_unfollow_requests,
        }
    }
}

impl PartialEq for Follow {
    fn eq(&self, other: &Self) -> bool {
        self.req_id == other.req_id && self.follow == other.follow && self.whom == other.whom
    }
}

struct FollowAnalysisData {
    log: Vec<Follow>,
    log_size: usize,
    last_id: Option<u64>,
    current_follows: Vec<Follow>,
    unfollows: Vec<Follow>,
}
impl FollowAnalysisData {
    fn to_followed_strs(&self) -> Vec<String> {
        self.current_follows
            .iter()
            .map(|f| f.whom.clone())
            .collect()
    }
}

/*
Frontend 1  F G  U1     G->OK
Frontend 2    G      U2           G ->OK
GC                 G         xU1
*/
