## Questions
We should try to get some of these questions answered in Thursday Prof's OH

- What are we allowed to modify?
    - Can we modify libraries given? 
    - Can we change `rpc.proto`?
- Backend Storage Servers
    - Can Storage Server backends communicate with eachother?
    - Can Storage Servers have additional state (besides MemStorage) for storing data
- Is keeper required to coordinate synchronization (vs backends)
- How will this be tested? Eg will you insert your own Storage components?
- What can the frontend do/know about?
    - Is frontend allowed to know anything about storage?
    - Should our "storage + backend + keeper" be swappable?
- Expected consistency model
- Which timing requirements apply from lab2?
- Constraints on how much data can be migrated?
    - Can every single backend have all the data?
- Do I have time to backup if I know I'm going down?
- Client/Frontend *cannot die*. The BinStorageClient is guaranteed to be able to finish replication
- Advised to have all operations be logged: list remove and list append are part of the log...?
    - Move responsibility from write time to read time

hopefully only changing BinStorage
now there are multiple servers per bin
keeper ensures you're making use of all the backends are available
still have to meet performance req from lab 2, cant just store everything in all storages

find a new one
- either backend figures it out? keeper figures it out?

Would you recommend reading next paper before deisinging

"Who decides when the backend is joining

Keeper decides when things have joined/left, needs to write to binstorage about this?

What should be swappable?
- keeper is not swappable, backend is not swappable, these are coupled
