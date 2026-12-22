# Day 4 · Can a node tell when a peer has crashed?

## Start here

Double-click Day4.cmd on Windows. Three C++ server processes start on free loopback ports, each with its own WAL. Python creates a temporary configuration, starts the processes, sends ordinary TCP client queries, and stops and restarts C. The C++ processes decide whether their peers are reachable. The launcher never informs A or B that it stopped C.

After the demonstration, try these commands one by one at the lab prompt.

    STATUS
    C GET city
    A GET city
    STOP C
    STATUS

Wait at least two seconds, then try these.

    STATUS
    A PING
    START C
    C GET city
    STATUS
    QUIT

QUIT cleans up the demo processes and their temporary logs. Use manual mode for persistent data. A node in the demo cannot access your existing practice.wal.

## 1. From threads to nodes

A node is one independently running server. Its ID is a stable logical name such as C. A PID identifies one running process and changes on restart. A port selects a network endpoint. A WAL identifies the persistent records this process can restore.

Day 3 threads share a map inside one process. On Day 4 processes have different maps. Mutexes protect shared memory inside a node. Messages carry information between nodes. These three processes share one physical laptop and can all fail if the laptop loses power.

In src/membership.hpp follow Membership from file open to the ID and port map. The file is static membership. Everyone starts with the same list. Suspecting C does not remove C from the list. IDs must be unique uppercase letters, digits, hyphens or underscores, 1–16 characters. Use unique ports 1–65535 and 2–16 members. Changes require coordinated restarts. Use a different directory for each independent cluster because WAL names derive from IDs.

## 2. Follow one heartbeat

For node A checking B, the exchange looks like this.

    A sends      NDB1 PROBE A 12345-7    --> B
    A receives   NDB1 ACK B 12345-7      <-- B

Read Cluster::probe_all and receive_one in src/cluster.hpp. A probe is a short request. An acknowledgement (ACK) echoes its token. The token combines a local startup clock value with a sequence number. A accepts an ACK only from the configured loopback port of the named peer for the current outstanding token. A successful reply clears the token. This prevents a duplicate or an older reply from refreshing the timer. These checks do not authenticate peers.

B also sends its own probes to A. Receiving a probe is insufficient to prove that a round trip is possible. The four steps for one A-to-B check are send, receive at B, reply, receive at A. Loss in either direction can cause a timeout.

TCP carries the database commands, including CLUSTER. UDP carries small self-contained datagrams that can be lost, reordered or duplicated. The next round sends a fresh probe. TCP and UDP can use the same numeric port because they have separate transport namespaces.

## 3. Measuring silence

Every node has a dedicated monitoring thread. It attempts a new round about every 250 ms. It uses std::chrono::steady_clock to measure locally elapsed time. Wall-clock adjustments and differences between the machines' date settings do not enter the calculation.

| Time since the last accepted reply, or startup if none | Local label |
| --- | --- |
| Less than 750 ms, no valid reply yet | UNKNOWN |
| Less than 750 ms, reply received | UP |
| 750 ms to under 2,000 ms | SUSPECT |
| At least 2,000 ms | UNREACHABLE |

A fresh matching reply brings a peer back to UP. The label is computed when CLUSTER is queried. The interval and thresholds are lab settings. Three or eight nominal intervals correspond to those timeouts, but the code measures elapsed time rather than counting missed packets.

Example: the final accepted ACK arrived 100 ms before a crash. Suspicion can start roughly 650 ms after the crash. Unreachability can start about 1,900 ms after it. The polling interval and thread scheduling affect when you first observe each status.

The command CLUSTER might return SELF A B:UP:17 C:UNREACHABLE:2100. A is the observer. A last heard a valid reply from B 17 ms ago and C 2,100 ms ago. A dash means no reply yet. The lab's STATUS command requests each running node's view in sequence. It is not a simultaneous global snapshot.

## 4. Why this detector can be wrong

A crash, an overloaded peer, a delayed scheduler or dropped packets can all produce silence. Conversely the UDP thread could respond while all database workers are blocked. UP means a recent round trip on the heartbeat path. Check PING separately for the database request path. Neither check proves that writes can be persisted.

In src/cluster.hpp the monitor alone updates the outstanding tokens. A mutex protects last_ack timestamps shared with CLUSTER readers. An atomic flag requests thread shutdown. The monitor does not acquire the database mutex. This separates network monitoring from disk sync.

Two observers may disagree. A failure detector provides evidence, not consensus. With a fixed membership of three, a future Raft vote would need two votes. A locally suspected voter still counts toward the configured size. This version has no votes, leaders, quorum rules or replication. All nodes accept independent local writes.

## 5. Manual persistent cluster

In three separate PowerShell windows opened in the project folder, use one command per window.

    .\build\nimbus.exe node A cluster.conf
    .\build\nimbus.exe node B cluster.conf
    .\build\nimbus.exe node C cluster.conf

Open a fourth window.

    .\build\nimbus.exe cli 7101

Enter CLUSTER or PING. Stop C with Ctrl+C in its server window. Watch CLUSTER on A, then restart C with its original command. Stop the remaining servers when done. Files cluster-A.wal, cluster-B.wal and cluster-C.wal remain next to the configuration. Keep the node IDs unchanged to recover the same data. The standalone serve command still works and reports STANDALONE for CLUSTER.

## 6. Interview exercises

* Why keep an unreachable member in the configuration? Removing it automatically can let different partitions change quorum rules independently and make conflicting decisions.
* How much traffic does this design generate? With n nodes, each sends n−1 probes per round. At four rounds per second, there are about 4n(n−1) probes and as many replies per second in a healthy cluster. Three nodes exchange about 48 datagrams per second. This quadratic traffic favors small clusters.
* What would shorter timeouts change? Faster detection can increase false suspicions during routine delays. Measure real latency and scheduling variation before tuning production settings.
* Why did C recover Pune? Its own WAL survived the process failure. A still reports NOT_FOUND. Losing C's disk would lose that value.
* How do these messages differ from Raft heartbeats? Every peer probes every other peer for reachability. Raft heartbeats come from a leader and carry term and log information under a consensus protocol.

The test in tests/test_cluster.py keeps a UDP peer alive while withholding valid ACKs. It sends old tokens, an incorrect identity and a correct token from the wrong port. Only a fresh valid ACK restores health. That is the experiment to explain when asked whether silence proves a crash.
