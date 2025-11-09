- How does Keeper communicate with BinStorage??
    - Are we supposed to define our own RPC with keeper.proto?

- new_bin_client
- serve_keeper
- new_front 

BinStorage
- wraps key value server

Front End Server
- stateless

- When a caller calls get("some-key") on the bin "alice", for example, the bin storage client translates this into a get("alice::some-key") RPC call on back-end 0.
- Tribbles obviously are saved in the storage corresponding to each user
    - Maybe the key can be logical timestamp..? So we can easily call .keys().sort() and get most recent


Front End Server

BinStorage
- Use the logical clock as part of the key
- ONE Write RPC call for any updates!
- Storing Posts
    - alice::post::lclock : tclock,message
- Storing Follows
    - alice::follow::bob : lclock
        - Consider alice::follow : [bob1, bob2]
    - KeyList vs not KeyList? We do have ListRemove..
        - Why do we need a "log of follows/unfollows"?
- API
    - sign_up(user) : new bin, tell keeper?
    - list_users() : Ask keeper and cache..? BinStorage forwards request to Keeper
    - post() : set(user::post::lclock, "tclock,message")
    - tribs() : keys(Prefix(user::post))
    - follow() : set(user::post::lclock, user2)
    - unfollow() : set(user::post::user2, lclock)
    - list following() : keys(Prefix(user::follow))
    - is_following() : get(user::follow::user2)
    - home() : for each in following(): tribs(Prefix:: last 10 sec?) ???
- Clock Sync
    - Every second ask Keeper: myclock = clock(myclock)


Keeper
    - MemStorage? Or just a vector of users and a clock
    - Maintains max of all clocks
        - We don't need clock for each backend right?
    - Maintains list of users


Tests
- Setup
    - Multiple BackHandlers
        - Spawns a StorageServer from lab1
    - One KeeperHandler


RequestID (FrontendID, LocalCount)


(A, 200) follow bob
(B, 5) follow bob


follows : [(A, 200, bob), (B, 5)]


### V2

- VirtualStorage
    - meta::
        - users  : List(Username)
    - users::alice
        - ::tribs    : List(SerializedTrib)
            - users::alice::tribs
        - ::follows  : List(SerializedFoll)


FrontEnd
- API
    - sign_up(user) : append(meta::users, username)
        - If there are concurrent sign-ups, both sign-ups may succeed

    - list_users() : list_get(meta::users), then deduplicate

    - post() : list_append(users::alice::tribs, SerializedTrib)
        - Where does lclock in the trib come from? BinStorageClient

    - tribs() : list_get(users::alice::tribs)
        
    - follow() : list_append(users::alice::follows, (bob, follow, ReqID)) ; list_get(::follows) -> Succeed if ReqID is first in Log
    - unfollow() : list_append(::follows, (bob, unfollow, reqID)) 
    - list following() : list_get(users::alice::follows)
    - is_following() : list_get(users::alice::follows)
    - home() : for each in list_following(), tribs(). 
- Clock Sync
    - Keeper broadcasts clock(lastMaxClock) in parallel to all, then finds max from responses
    - Run every 1 sec
    

- alltribs `Vec<Vec<Trib>>`


- Garbage Collection
    - Every 100 sec?
    - users::alice::tribs -> list_get(), list_remove() all but 100
    - users::alice::follow -> list_get(), list_remove() all duplicates


list_append(bob1)
list_append(bob2)

GC
list_get() -> bob1, bob2
list_remove(bob2)

bob2 client
list_get() 
