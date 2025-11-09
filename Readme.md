## Twitter backend mini clone (implemented with an eventually consistent key value store)

### Overview 
![88205](https://github.com/user-attachments/assets/f2b28ed6-588b-4e4e-a390-072d794e195c)

## Operational Requirements

- There could be up to 300 backends. Backends may join and leave at will, but you can assume that at any time there will be at least one backend online.
- If there are at least three backends online at all times, there will be no data loss.
- There will be at least 1 and up to 10 keepers. Keepers may join and leave at will, but at any time there will be at least 1 keeper online.

### Run
$ cargo run --bin bins-mkcfg -- --backs 3 --keeps 1

This will generate a file called bins.json under the current directory. 
--backs 3 means there will be in total three back-end servers and --keeps 1 means that there will be one keeper. For bins-mkcfg, there can be at most 300 back-ends and 10 keepers.

1. Launch the backend 
cargo run --bin bins-back
2. Run the keeper 
$ cargo run --bin bins-keep
3. Use the frontend 
cargo run --bin trib-front -- -s lab

### Backends

Our backends can be in one of three states: 1. Dead, 2. Ready or 3. Joining. The joining state corresponds to a backend which is alive but does not have the right data to start its operations (we require that a keeper mark this backend ready). A ready backend is in operational state (read and write requests to it can be made). A special key is set in the backend when a keeper marks it as ready after data movement.

### VirtualBinClientWrapper

The new implementation of the BinStorageClient uses a wrapper around the previous BinClient (we call it the VirtualBinClientWrapper) which is responsible for identifying the correct backend(s) to read/write from. The identification of the backends is done by hashing the name and identifying the responsible primary and backup.

For any read request, we identify the primary backend (in ready state) which is responsible for the "user" (a named bin) and use this to process the request. If the primary dies during our processing, we move on to the backup and perform the same request (and this is guaranteed to not die by design as only one backend can die in 30s).

For any write request, we identify the primary backend (in ready state) which is responsible for a "user" and use this to process the request. If this fails, then we simply write to its backup and the backup of the backup (these cannot fail due to the 30s rule in the constraints). If the write to primary succeeds and if no backend responsible for the "user" is in Joining state, we attempt a write to the backup (this could fail and we just proceed to write to the next backup). If there is a the backend in Joining state which is responsible for the "user", then we write to it instead of the old backup.

Any write request (be it list_append() or set()) is transformed into a list_append() operation for a log that we maintain per key (the key is prefixed with an appropriate string to ensure that the logs for KeyList operations are different from the log for KeyString operations). Any list_remove() operation is transformed to a list_append() log operation recording that the key-value pair has been removed.

Any read operation (be it get() or list_get()) is transformed to a list_get() operation for the corresponding log. The log is fetched and parsed to get the correct data.

### Keepers

Since there are multiple keepers, we distribute the responsibility of: 1. Syncing the clocks and 2. Identifying backend joining or dying; to ensure that 2 keepers are responsible at any time for any given backend (when at least 2 keepers are available). This assignment of responsibility is done by using the modulo operator on the backend index (i.e. % num of keepers). This ensures that if a keeper fails during any replication operation, the replication still occurs correctly since there is another keeper performing the same (the append log ensures that repeated entries don't cause an erroneous state -- since all distinct entries are timestamped uniquely).

A keeper runs 5 threads for its operation --

1. `run_sync` -- which syncs the clocks across all backends it is responsible for and uses this `clock()` call as an indication of the aliveness of the backend. If there is a change in the state of any backend (that it is responsible for), a signal is send to the event handler.

2. `backend_event_handler` -- listens for an event about a backend coming alive / dying. If a backend comes alive, then data that it will be a primary and backup for is identified from the existing backends and transferred to the new backend. If a backend dies, then the data for which it was a primary and backend is transferred appropriately (details about the transfer can be found at the end).

3. `run_keeper_check` -- pings all the keepers to check if they are alive, if any new keeper is detected or a keeper's death is detected, then the responsibility is reduced or increased respectively by determining the backends the keeper is responsible for.

4. `keep_listener.ping_listener` -- responds to the `run_keeper_check` when the keeper is alive.

5. `shutdown_signal` -- Kills all the threads corresponding to the keeper when a shutdown signal is received.

**Data transfer (death of a backend)--**

        Let 1,2,3,4,5 denote the chunks of data that a backend is responsible for -  

        |  1  |  2  |  3  |  4  |  5  |

              A     B     C     D     E

        Initial state -- A contains 1(primary duty) and 5(backup duty) and so on...

        Now, suppose Node C dies

        |  1  |  2  |  3  ,  4  |  5  |

              A     B    xxx    D     E

        Changes:

        E: 4,5  -->  **3**,4,5 (E must now contain 3 (as backup),4(as backup) and 5(as primary))

        Transferred from backend D (which had 3 as a part of its backup duty)

        D: 3,4  -->  **2**,3,4 (D must now contain 3,4 (as primary) and 2(as backup))

        Transferred from B (which had 2 as a part of its primary duty)

**Data transfer (new backend comes alive)--**

        Initial state -- D contains 3,4(primary duty) and 2(backup duty) and so on...

          |  1  |  2  |  3  ,  4  |  5  |

                A     B    xxx    D     E

        Now suppose C comes alive -

            |  1  |  2  |  3  |  4  |  5  |

                  A     B     C     D     E

        Changes:

        C: _     --> 2,3  (get 2(backup duty),3(primary duty) from D)

        D: 2,3,4 --> 3,4  (remove 2 as it is no longer the backup for it)

        E: 3,4,5 --> 4,5   (remove 3 as it is no longer the backup for it)


