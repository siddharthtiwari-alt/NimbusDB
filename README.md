# NimbusDB

[![Build and test](https://github.com/siddharthtiwari-alt/NimbusDB/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/siddharthtiwari-alt/NimbusDB/actions/workflows/ci.yml)

A C++17 key-value store that demonstrates Raft replication on one machine. Run three independent processes, drop a reply after commit, compact the log and crash the leader. The demo checks whether the new leader remembers both the write and its original reply.

[Engineering review](docs/DAY10.md) · [Benchmark data](docs/day9-results.csv) · [Failover demo](day10.py)

## Run the failure demo

Use a C++17 compiler with thread support and Python 3.10+ on PATH. Python uses the standard library. The C++ server and CLI run independently of Python.

**Windows** with MinGW-w64 g++ such as [w64devkit](https://github.com/skeeto/w64devkit/releases). Run in PowerShell from this directory. Double-clicking Day10.cmd builds and runs the same demo.

```powershell
.\Build.cmd
python -u day10.py
```

**Linux** with g++ and Python 3. The Linux workflow is included for CI. Local verification was on Windows.

```sh
mkdir -p build
g++ -std=c++17 -Wall -Wextra -Wpedantic -O2 -pthread src/main.cpp -o build/nimbus
g++ -std=c++17 -Wall -Wextra -Wpedantic -O2 -pthread src/lock_lab.cpp -o build/lock_lab
python3 -u day10.py
```

Look for `Cached reply = VALUE 1`, three counters at `VALUE 2` and a final `PASS`. Node names and terms vary. Each scripted cluster uses temporary journals and OS-assigned loopback ports. The launcher kills only the processes it starts.

## Follow a request

```mermaid
flowchart LR
    C[Client] -->|TCP| W[Leader worker pool]
    W -->|bounded queue| R[Raft monitor]
    R -->|sync entry| J[(Leader journal)]
    R -->|UDP AppendEntries| F[Follower monitors]
    F -->|sync entries| D[(Follower journals)]
    F -->|acknowledge| R
    R -->|quorum and commit| M[Key-value map and receipts]
    M -->|resolve pending reply| W
    W -->|TCP response| C
```

- [Workers](src/workers.hpp) serve one command per TCP connection. The [monitor](src/cluster.hpp) owns Raft state. A worker can wait for a result without holding the queue lock.
- [Elections](src/election.hpp) persist terms and votes. [Replication](src/replication.hpp) checks the previous index and term, repairs conflicting suffixes and advances the commit index under Raft's current-term rule.
- [ONCE](src/retry.hpp) caches a command and its result by request ID. Retry the identical command with the same ID after an uncertain outcome.
- [Snapshots](src/snapshot.hpp) preserve applied rows and receipts. [Journal replacement](src/wal.hpp) keeps the local vote and term plus a compatible suffix. A lagging follower can install a snapshot in chunks.

## Explore the system

After building, use python3 in place of python where needed.

| Command | Experiment |
|---|---|
| `python day6.py --interactive` | Run STATUS, send a command to the leader, stop it and observe re-election |
| `python day7.py` | Split five nodes into groups of two and three, then heal the partition |
| `python day8.py` | Measure recovery, compact a journal and catch up a follower |
| `python day9.py` | Open the dashboard and run a 30-second write test |
| `python day9.py --bench` | Write a fresh benchmark to build/day9.csv |
| `python -m unittest discover -s tests -v` | Run the unit and multi-process integration suite |

For a persistent cluster, follow the [manual setup](docs/DAY6.md) with the supplied [configuration](cluster.conf). Keep the membership fixed and all nodes on the same build. The standalone serve mode has no replication. Only lab mode enables simulated packet faults.

## Measured behavior

One Day 9 Windows run used three processes, loopback networking and a shared INCR counter. Each client waited for a reply before opening the next connection. Every trial checked the reply sequence and final counter on each replica.

| Clients | Successful writes | Errors | Writes/s | P50 ms | P95 ms | P99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,243 | 0 | 41.38 | 31.23 | 40.91 | 60.60 |
| 4 | 4,742 | 0 | 158.00 | 19.03 | 51.85 | 57.32 |
| 16 | 10,572 | 0 | 351.87 | 44.82 | 50.76 | 54.10 |

These are single 30-second trials. They measure end-to-end client time with live probes. Hardware, caches, run order and scheduling affect results. [Method and limitations](docs/DAY9.md).

![Local monitoring dashboard during a separate live run](docs/dashboard.png)

## Scope and failure model

This educational system assumes trusted local peers and a fixed configuration. It models crashes and packet faults. All nodes on one machine share the same physical failure domain. It has no authentication, transport encryption, dynamic membership or multi-key transactions. Journals are plaintext. Use disposable data.

Normal replica reads go through the replicated log. LOCAL reads may be stale. A timeout leaves the outcome uncertain. Compaction is manual and synchronous, snapshots are buffered up to 32 MiB and receipts grow without eviction. A missing journal cannot be distinguished from a fresh node. Keep backups. The tests cover specific histories and process restarts. They do not prove linearizability or power-loss durability.

## Learn in order

[Storage](docs/DAY1.md) → [WAL](docs/DAY2.md) → [Concurrency](docs/DAY3.md) → [Membership](docs/DAY4.md) → [Elections](docs/DAY5.md) → [Replication](docs/DAY6.md) → [Partitions](docs/DAY7.md) → [Compaction](docs/DAY8.md) → [Observability](docs/DAY9.md) → [Final review](docs/DAY10.md)

The design follows [Ongaro and Ousterhout's Raft paper](https://raft.github.io/raft.pdf), especially Figure 2 and sections 5–8. The wire format, journal and lab harness are specific to this implementation.
