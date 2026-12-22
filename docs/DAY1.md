# Day 1 · Where does a database value live?

## 1. Predict the result

Suppose an app sends SET city Bengaluru to server A. A replies OK. The next read goes to server B. What should happen?

Today B says NOT_FOUND. The client reached a different process with its own memory. Even if the processes use identical code on one laptop, their state is separate. A distributed database needs a protocol specifying how those processes cooperate and what a successful write guarantees.

Run Start.cmd. Watch the port in the first column. The two servers are both running when the same key gets different values. A fresh process has an empty map. These observations illustrate two separate engineering problems.

* Durability asks whether a successful write survives a restart.
* Replication asks how another node obtains a copy. Even two copies need an ordering rule when writes conflict.

Two processes on one machine simulate separate nodes. They share power, disk and operating system failure risks.

## 2. Trace one command

    Your keyboard
         |
         v
    main.cpp   cli reads SET city New Delhi
         |
         v
    ask() opens a TCP connection to 127.0.0.1 and a port
         |
         v
    tcp.hpp    send_line appends a newline
         |
         v
    serve() accepts the connection and read_line collects bytes
         |
         v
    store.hpp  execute updates the map, returning OK
         |
         v
    send_line writes OK and a newline back to the client

An IP address identifies where to connect. 127.0.0.1 means this computer. The port selects a listening endpoint. A socket is the operating system handle the program uses to communicate. The listening socket stays open. Each accepted socket serves one request. Our CLI looks like one ongoing session but opens a new connection for every command. This simplifies the first implementation and adds connection overhead.

## 3. Read the C++ in this order

1. src/store.hpp. A class groups data and operations. The private rows member is an unordered_map from string keys to string values. Each Store instance has its own rows. Passing a const string reference lets execute read the input without copying or modifying it.
2. SET uses insert_or_assign. The same key replaces its old value. Splitting at the first two spaces preserves the rest of a multiword value. GET uses find. Using rows[key] for a missing key would insert an empty value and unexpectedly increase SIZE.
3. src/main.cpp. The Store is created before the accept loop. Moving it inside would reset the database after every command. Requests run one at a time, so no two client handlers modify the map concurrently.
4. src/tcp.hpp. The Socket destructor closes the handle when its owner leaves scope. This C++ technique is called RAII. Copying is disabled so two objects cannot accidentally close the same handle.
5. tests/test_node.py. Read test_partial. A broken connection midway through SET must leave the map unchanged. Then read test_fragmented. Its 900-byte value requires multiple reads because the receive buffer holds 512 bytes.

## 4. The wire contract

Commands are uppercase. One request ends with LF. Keys contain 1 to 128 bytes with no ordinary spaces. Values are nonempty and may contain spaces. Control characters are rejected. Each request has a 4096-byte limit before LF. The CLI adds LF automatically. The network code collects a whole line before executing. TCP preserves byte order but has no concept of commands. A fixed buffer alone cannot tell you where one command ends.

| Request | Result |
| --- | --- |
| PING | PONG |
| SET name Sid | OK |
| GET name | VALUE Sid |
| SIZE | COUNT 1 |
| DEL name | DELETED |
| GET name | NOT_FOUND |
| SET name | ERR missing value |

QUIT is a local CLI instruction. It leaves the server running in manual mode. The demo coordinator stops only the processes it started.

## 5. Practice before the interview

**Why is a lookup often described as O(1)?** A hash directs the lookup to a bucket. With well-distributed hashes, the average number of entries examined is constant. Collisions can lead to O(n) worst-case work for n keys. Hashing a string also takes time proportional to its length. Parsing and returning a large value cost time too.

**What exactly does OK guarantee?** The process applied the operation in memory before replying. Nothing has been flushed to disk or confirmed by another node.

**If the client times out, did the write fail?** You cannot tell from the timeout alone. The server might have applied it before losing the reply. Repeating SET with the identical value has the same effect in isolation. A retry could overwrite a newer concurrent update. This motivates request IDs and deduplication.

**Why not add threads immediately?** Serial execution makes the order clear. A slow client can delay others despite the socket timeouts. Threads would require synchronization for shared state. A single event loop with nonblocking I/O is another option.

**Can I claim Raft yet?** No. We have independent servers and a client. Raft later adds roles, terms, elections, log replication and rules about which entries are committed. A three-node majority is two. Two processes that both independently accept writes do not provide consensus.

## 6. Exercise

On A set course to C++, then overwrite it with Distributed Systems. Predict SIZE. Switch to B and query course. Explain both results aloud. Next, try implementing EXISTS key using find, and add a test proving it leaves SIZE unchanged.

Day 2 will add a write-ahead log. Before writing any code, decide when to send OK and what recovery should do with a partially written final record.
