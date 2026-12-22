# Day 8 | How much history does a database need?

Run Build.cmd, then Day8.cmd. Python starts temporary C++ processes and checks their replies. Everything runs on loopback with the tools from earlier days. QUIT closes the lab and removes its temporary data. Use the same binary on every replica. Keep backups before upgrading persistent journals. Older builds cannot read NDS1.

## 1. Predict the answer before running the lab

Imagine the following entries. An index is a permanent position in Raft's ordered history. A term identifies an election period.

| Index | Command | State after applying it |
| --- | --- | --- |
| 1 | NOOP | Empty |
| 2 | SET book ... | One book |
| 3 | ONCE abc INCR views | views = 1, receipt abc = VALUE 1 |
| 4 | INCR views | views = 2, receipt abc still = VALUE 1 |
| 5 | SET city Pune | Same book and counter, plus city |

A snapshot at 4 saves the database as it stood after 4. Log compaction replaces entries 1 through 4 with that snapshot. Entry 5 is the **suffix**, the remaining part of the log. Recovery loads the image and applies committed entries after it.

Why save the receipt? A client might lose the reply to request abc. Repeating abc must return VALUE 1 while the counter stays at 2. Without that receipt a retry could raise it to 3. Each unique ID consumes space.

## 2. Find the safety rule in C++

Open [replication.hpp](../src/replication.hpp). Follow apply_through, compact and publish.

- LAST is the newest entry stored locally. It might be replaced after an election.
- COMMIT is the last entry this node knows is committed.
- APPLIED is the last command whose effects are already in memory.
- BASE is the last index represented by the snapshot. BASETERM is its original term.

The invariant is **BASE <= APPLIED <= COMMIT <= LAST**. NimbusDB applies synchronously, so APPLIED and COMMIT normally agree when you inspect them. Take a snapshot at APPLIED. If LAST is 6 and APPLIED is 4, preserve entries 5 and 6 on disk without exposing their effects.

Vector slot zero holds the boundary term for the next AppendEntries consistency check. With BASE = 4, index 5 lives at slot 5 - 4 = 1. RETAINED = LAST - BASE. Absolute indexes never restart at zero. In [snapshot.hpp](../src/snapshot.hpp), STATE1 contains quoted key/value rows and retry receipts. The monitor owns these maps, so a concurrent write cannot change them halfway through capture.

## 3. How InstallSnapshot works

RPC means remote procedure call. One process asks another to perform an operation using messages. Here a leader discovers that the next entry a follower needs is already compacted. See message and receive in [election.hpp](../src/election.hpp), plus [raft_rpc.hpp](../src/raft_rpc.hpp).

```text
Leader with BASE 4                     Follower with LAST 1
INSTALL offset 0      ----------------> buffer bytes
                      <---------------- INSTALLED next 1024
INSTALL offset 1024   ----------------> buffer bytes
                      <---------------- INSTALLED next 2048
INSTALL offset 2048   ----------------> buffer bytes
                      <---------------- INSTALLED next 3072
INSTALL offset 3072   ----------------> verify and persist 3,870 bytes
                      <---------------- INSTALLED next 3870
APPEND prev 4, entry 5 ---------------> check term at 4, append 5
```

Each UDP request carries the leader identity and current term, included index and term, byte offset, total size, CRC32 and up to 1,024 bytes. Total size tells us when the transfer ends. A partial acknowledgement reports progress in RAM. Lost packets can be sent again on a heartbeat. Duplicate chunks do not append twice. A restarted receiver requests offset zero. An old leader gets DENY. A snapshot at or below COMMIT cannot roll state back.

Once complete, the receiver checks the checksum and decodes into temporary maps. The single monitor finishes publication before replying or serving another request. An existing suffix survives only if the receiver has the same index **and** term at the boundary. Otherwise its later entries could belong to a different history. The follower keeps its own current term and vote. The leader's vote never travels inside the image. Fixed cluster membership comes from the shared configuration.

Compare with section 7 and Figure 13 of [Ongaro and Ousterhout's Raft paper](https://raft.github.io/raft.pdf). NimbusDB uses its own UDP format and offset replies.

## 4. What survives a crash?

[wal.hpp](../src/wal.hpp) writes a new .raft.stage file beside the journal. It contains an NDS1 frame with local election metadata and the snapshot, then ordinary NDB1 entry frames for the retained suffix. The code flushes the staged file and replaces the journal using [log_file.hpp](../src/log_file.hpp). A separate lock file protects the handoff. Startup reads the main journal and ignores abandoned staging data. It restores the snapshot boundary and processes later entries and commit markers in order. A pending entry remains invisible until committed.

A bad snapshot checksum or a truncated NDS1 frame stops startup. CRC32 detects accidental damage and provides no authentication. An entirely missing or empty journal looks like a fresh node. Keep independent backups. These tests cover process restarts and simulated file damage. They cannot establish power-loss behavior on every filesystem.

## 5. Measure the work

[day8.py](../day8.py) writes a synthetic valid journal in a new temporary directory. It contains a term/vote record and 20,000 SET entries with 20,000 commit markers across 50 keys. The benchmark starts one process five times per phase and checks APPLIED, key count and k0 every time. One Windows run gave these results.

| Measure | Before | After |
| --- | ---: | ---: |
| Journal bytes | 1,302,701 | 1,087 |
| Median C++ replay including final sync | 188.322 ms | 0.736 ms |
| Median process launch through LISTENING | 211.340 ms | 25.117 ms |

RECOVERY_US measures replay in microseconds. Divide by 1,000 for milliseconds. Launch includes process and socket setup. Neither measure includes leader election or the cost of producing the snapshot. OS caches were left enabled. Repeated overwrites make this a favorable case. If every write creates a new key or receipt, the image can stay large. Recovery work scales with image bytes plus later records.

## 6. Try it yourself

At the prompt, run STATUS. Pick any running node, for example A. Run A RAFT, A SNAPSHOT, then A RAFT again. Predict which counters change. BASE advances to APPLIED, RETAINED falls to zero if there is no pending suffix, and LAST stays constant on an idle node. INSTALLS counts completed remote installs in this process and resets on restart. A LOCAL GET views is a diagnostic that may be stale. Use the current leader for regular GET.

Run `python -m unittest discover -s tests -p test_snapshot.py -v` for [the focused experiments](../tests/test_snapshot.py). Look for the case where a follower voted for C in term 9, installs an image ending in term 7, restarts and refuses to vote again in term 9.

**Interview question.** Why keep the boundary term when the old commands are gone? The leader still needs a way to prove that the next entry extends the same history. The pair (last included index, last included term) supplies that check.

**Design limits.** Local compaction is manual. Transfers are automatic. Serialization and disk writes pause the monitor and can delay heartbeats. Images are capped at 32 MiB and buffered in memory. The staged journal needs extra disk space. Large workloads would benefit from background snapshots of a consistent view and a safe receipt retention policy. This lab assumes trusted local peers.
