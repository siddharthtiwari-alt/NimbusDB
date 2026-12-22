# Day 6 · When is a write safe to acknowledge?

## Run the experiment

Double-click Day6.cmd or run python -u day6.py --interactive after building. Each run starts three C++ replica processes on free loopback ports. The Python script asks questions and kills or restarts processes. The C++ servers make every voting, replication and commit decision. All files in this lab are temporary. Earlier practice databases are untouched.

At the prompt, run STATUS. If A is the leader, try the following lines. Otherwise substitute the actual leader for A and a follower for B.

    A SET course distributed systems
    A INCR visits
    A GET visits
    A RAFT
    B LOCAL GET course
    STOP A
    STATUS

Wait for a new election. Use STATUS again. Ask the new leader for GET course. Restart A with START A, then watch STATUS until it catches up. QUIT stops the processes. LOCAL GET and LOCAL SIZE are deliberately stale diagnostic reads. A follower refuses normal reads and writes and gives its latest leader hint. That hint can itself be outdated.

## Four numbers to keep separate

| Field | Meaning |
| --- | --- |
| TERM | Election epoch. A new election increases this number. |
| LAST | Highest index saved on this replica, including tentative entries. |
| COMMIT | End of the prefix this node knows is committed. |
| APPLIED | Last committed command executed on its in-memory map. |

The invariant is APPLIED ≤ COMMIT ≤ LAST. Our monitor applies committed entries synchronously, so published snapshots normally show APPLIED equal to COMMIT. Index zero is a sentinel with term zero. A new leader appends a no-op. The first user write can therefore be at index 2. An entry's term is the term that created it. Its index is its position.

## One round trip, by hand

Suppose A leads in term 3. The three logs agree through index 4, whose term is 2. A wants to set city to Pune.

    TCP client -> A       SET city Pune
    A syncs entry 5       index 5, term 3, command SET city Pune
    A -> B and C          RAFT2 APPEND A 3 4 2 4 3 SET city Pune
    B -> A                RAFT2 MATCH B 3 5
    A commits             sync commit marker 5, apply 5, reply OK
    A -> B                RAFT2 APPEND A 3 5 3 5 0

An RPC (remote procedure call) describes an operation and a response between processes. Here the C++ monitor encodes it in UDP messages. APPEND carries sender, current term, previous index, previous term, leader commit index, then entry term and command. The last zero on the final packet means no entry. This heartbeat still verifies the prefix and communicates the new commit index.

Before acknowledging, B verifies index 4 has term 2 and synchronizes the entry to its local journal. At that moment B may still know only commit 4. A plus B is a majority. C can catch up later. Losing a datagram causes a later retry. A matching duplicate does not execute INCR twice.

## Why a follower can reject an append

Open src/replication.hpp. The leader keeps nextIndex (the position it plans to send) and matchIndex (the highest position confirmed) for each peer. In RAFT these are NEXT_B and MATCH_B for B.

1. If the follower lacks the previous index or its term differs, it replies REJECT. The leader backs up and retries. Old rejections cannot move nextIndex behind confirmed matches.
2. When the prefix matches, a new entry can be appended. An entry with a conflicting term replaces the uncommitted suffix. An already committed entry cannot be replaced.
3. Empty heartbeats do not erase a longer follower log. The follower advances commit only through the smaller of leaderCommit and the last index proven by this RPC. Unrelated local entries past that boundary stay invisible.

The disk journal is append-only. An E record at an existing index means logically discard the conflicting suffix and place the new entry there. The old bytes remain on disk. Replay repeats that operation. C records advance the durable commit boundary. A new process starts with an empty map and applies only committed entries in order. Each entry executes once per reconstructed state, including increments.

## How the leader decides

Consider three durable match indexes [5, 5, 3]. Sort descending and pick the second value because the required majority is two. Index 5 has two copies. In five nodes the third-highest index matters. A peer contributes at most one match index regardless of duplicate packets.

There is a second condition. A leader advances commit by counting copies only when the proposed boundary belongs to its current term. Counting replicas of an older-term entry alone can be unsafe. Once a current-term entry is committed, all earlier entries in that prefix are committed too. The leader's opening no-op establishes such a boundary even when no user commands arrive. See Figure 8 and section 5.4.2 of the Raft paper.

## Why election rules changed

Day 5 assumed empty replicated logs. Day 6 candidates advertise their last entry term and index. A voter first compares last terms. Only a tie uses length. A candidate with 50 entries ending in term 9 is behind a candidate with one entry ending in term 10. The election term in the request is separate from the last entry term.

Suppose B is stopped. A acknowledges a write after C saves it. Now A crashes. When B returns, it cannot win without C's vote. C rejects B's outdated log. C can win with B's vote and repair B. Even if C had missed the final commit notification, its new-term no-op can commit the inherited prefix. This is why the example kills A immediately after OK.

## Why a timeout differs from a rejection

After a majority becomes unavailable, an isolated leader may still think it leads. It can record a tentative proposal but cannot advance commit by itself. The demo shows LAST one ahead of COMMIT. LOCAL GET still returns the last applied value. After 1.8 seconds the client receives an unknown outcome. That deadline does not cancel the operation.

If this leader regains a majority in time, an outstanding entry could commit later. In the demo we instead stop it, elect a leader from the other two and replace its tentative suffix. Blind retries of INCR can increment twice. A production client needs request identifiers and durable deduplication.

## Trace the source

1. src/workers.hpp handles one TCP request. src/cluster.hpp queues client requests with a future. Waiting workers release the queue mutex. One monitor owns all Raft state.
2. src/election.hpp handles votes, proposes commands, dispatches AppendEntries and processes MATCH and REJECT. src/raft_rpc.hpp validates fields.
3. src/replication.hpp has payload, accept, acknowledge, commit and apply_through. The leader resolves the client promise only after applying a committed entry. Leadership loss returns an uncertain outcome to pending clients.
4. src/wal.hpp supplies checksummed, synced journal records. Each replica uses a single replica-ID.raft file for election metadata, entries and commit markers. Its Store has no second WAL.
5. tests/test_replication.py includes controlled peer messages to exercise the current-term restriction, conditional prefix matching and duplicate delivery.

## Manual persistent lab

Use one PowerShell window per server in the project directory.

    .\build\nimbus.exe replica A cluster.conf
    .\build\nimbus.exe replica B cluster.conf
    .\build\nimbus.exe replica C cluster.conf

Use a fourth window for .\build\nimbus.exe cli 7101 and enter RAFT. Connect to 7102 or 7103 if the reported leader is B or C. Type QUIT to close the client. Stop a manual node with Ctrl+C. Start it again with the same ID, configuration and directory to reuse its journal. Never mix replica, raft and node modes in a cluster or change voter identities in place.

## Limits to state in an interview

* Fixed, trusted loopback peers. No authenticated network, live membership changes, snapshots, request deduplication or automatic client routing.
* One entry per datagram. GET and SIZE use the replicated log for simplicity. This avoids answering a normal read from an isolated leader but increases latency and consumes disk space. LOCAL reads bypass quorum and may be stale.
* The journal grows and contains plaintext. Earlier node and election files are separate. No migration of old practice data occurs.
* No automatic resignation on quorum loss. Never use a reported role alone as proof a write committed.
* Tests use separate processes on one Windows laptop. They exercise crashes and restarts, not independent machine or power failures. The guarantee relies on durable file synchronization, correct peers, unchanged membership and intact storage.

Read [Ongaro and Ousterhout, In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf), Figure 2 and sections 5.3–5.4. Try explaining why a follower may have the bytes for an operation but not yet be allowed to return its value.
