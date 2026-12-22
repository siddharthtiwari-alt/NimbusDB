# Day 3 · What can safely happen at the same time?

Run Day3.cmd. The first five experiments use a temporary WAL. The last one is a standalone C++ program. Read each section below and predict the output before checking it.

## 1. Threads and processes

A process owns its address space. A thread is a path of execution inside a process. Each worker gets its own stack, including its current request and reply. The workers all refer to the same Store. On Day 1 two separate processes had separate maps. Today four threads in one process share one map.

Concurrency means several operations can make progress over overlapping time intervals. Parallelism means they actually execute simultaneously. A thread waiting for a network packet can yield the CPU while another thread handles a complete request.

    accept() in main.cpp
        |
        v
    waiting sockets (up to 16)
        |
        +---- worker A ---- read request ----+
        +---- worker B ---- read request ----+---- one Store mutex
        +---- worker C ---- read request ----+        |
        +---- worker D ---- read request ----+        v
                                               WAL + in-memory map

Each worker sends its own response after leaving the store. Responses can reach clients in a different order from the changes. A connection still carries one request.

Open src/workers.hpp. Workers::submit waits for space, moves the socket into a queue, unlocks and wakes one worker. The move transfers ownership so only one destructor closes the socket. Workers::run sleeps while the queue is empty. A condition variable's wait releases the mutex while sleeping and reacquires it before checking the predicate. A wakeup alone does not guarantee work is available. Another worker could have taken it.

The queue mutex protects waiting and stopping. The store mutex protects rows, the log sequence and failure state. No worker holds both at once. Four workers and sixteen queue slots are teaching choices. More clients can wait in the OS backlog and one accepted connection can wait for a queue slot. Four slow clients can still occupy every worker until their reads time out.

## 2. The lost update

The barrier in day3.py makes two clients finish GET before either sends SET. That forces this valid ordering even if the OS schedules threads differently.

| Step | Client A | Client B | Stored value |
| --- | --- | --- | --- |
| 1 | GET returns 0 | | 0 |
| 2 | | GET returns 0 | 0 |
| 3 | SET 1 succeeds | | 1 |
| 4 | | SET 1 succeeds | 1 |

This is a logical race. The result depends on the ordering of several individually safe operations. A C++ data race occurs when threads access the same memory without the required synchronization, at least one access writes and the conflicting accesses are not both atomic. That is undefined behavior. We reproduce the logical race while keeping C++ memory access synchronized.

## 3. One indivisible operation

Open src/store.hpp. In execute, std::lock_guard takes state_mutex on construction and releases it when leaving scope, including by exception. The guarded region is the critical section. For INCR the worker reads, validates, adds one, logs the resulting SET, synchronizes the log, updates the map and constructs the reply before another command enters.

INCR visits starts at zero when the key is absent. A signed 64-bit decimal value is required for an existing key. Invalid numbers and overflow return an error without changing the old value. The implementation uses a mutex, not a CPU atomic instruction. A standalone atomic integer would not also synchronize the WAL and map.

The server logs SET visits 42 rather than a second INCR operation. Recovery reuses the existing Day 2 parser. If one worker could log A then another log B, but RAM applied B before A, restart could change the answer. One mutex prevents this reversal. A storage failure marks the store failed before unlocking and the node exits. A client disconnect cannot undo an already committed update.

An atomic increment is still unsafe to retry blindly. A lost response could mean the first call succeeded and a retry adds one again. A request ID and a durable record of processed IDs would help.

## 4. The crash experiment

Eight clients issue twelve increments each. Check every returned number from 1 through 96 exactly once, then kill and restart the server. Recovery must return 96. Why does it report 104 WAL records? One city write, three counter resets, two stale SET writes, two initial INCR calls and 96 more increments. Reads and PING leave no log entries.

## 5. Deadlock without freezing your laptop

Read src/lock_lab.cpp. Thread A holds X and needs Y. Thread B holds Y and needs X. Neither can reach the point where it releases its first lock if both wait forever.

    A waits for Y held by B
    B waits for X held by A

The lab uses a rendezvous to ensure both first locks are held. Each thread probes the second with try_to_lock, then waits for the other probe to finish before releasing its own lock. Finally std::scoped_lock acquires the pair using a deadlock avoidance algorithm. The main thread calls join to wait for completion. The server takes a simpler approach by avoiding nested locks. Never call execute recursively from increment. A non-recursive mutex cannot safely be acquired again by its owner.

## 6. Interview drills

* Why a pool? It bounds active workers and reuses threads. Under load, requests queue and eventually face backpressure.
* Why keep network I/O outside the store lock? A slow reader should not prevent another worker from accessing the map.
* Why keep the disk sync inside? It preserves commit order and makes a simple recovery guarantee. It also delays all reads and writes during that sync.
* Would a reader-writer lock help? It could allow concurrent reads. Measure workload, contention and writer latency before adding complexity.
* Is this a distributed database? It is one multithreaded node. Threads share memory. Nodes exchange messages and must handle independent failures.
* Do these tests prove every possible schedule is safe? No. They check specific interleavings, load and recovery. Review lock lifetimes and test additional schedules.

## Exercise

Start a server and two CLI terminals as shown in README.md. Set visits to 0. Run GET visits in both terminals before either writes. Run SET visits 1 in each. Then reset to 0 and run INCR visits in each. Explain why the final values differ. As a next exercise sketch a compare-and-set command that updates a key only when its current value matches the caller's expectation.
