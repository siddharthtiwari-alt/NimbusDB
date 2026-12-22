# Day 5 · How does a cluster choose one leader?

## First experiment

Launch Day5.cmd or run python -u day5.py --interactive. Python starts three independent C++ processes on unused loopback ports. Each server decides for itself when to stand for election and who gets its vote. Python reads their reports, finds the actual leader and kills that process. It never appoints a replacement.

The launcher restarts the first leader after a second failure and eventually restores all three nodes. The lab prompt remains available. Try STATUS. If B is leader, try these lines one at a time, substituting the reported leader for B.

    B RAFT
    B EVENTS
    STOP B
    WATCH
    START B
    STATUS
    B EVENTS
    QUIT

WATCH polls for about 2.5 seconds and prints changes. EVENTS shows the last 12 different local election snapshots since this process started. A dot means no known leader or no vote. The history is volatile. The current term and vote survive process restarts. QUIT removes this disposable lab's files.

## What is agreed?

A consensus protocol lets several processes agree on decisions despite some failures. Raft uses elections to select who coordinates a replicated log. Day 5 implements the election portion with empty replicated logs. Agreement about leadership alone says nothing about whether a value is safely stored on multiple machines.

There are three states.

* Follower waits for leader messages and may grant a vote.
* Candidate starts a term, votes for itself and requests votes.
* Leader has received a majority in that term. It sends periodic heartbeats.

A term is an increasing integer, independent of wall-clock time. A node can skip terms while stopped. A term can finish without a winner. The same node can lead in multiple terms if elected again. A restart always begins as a follower, even if the node led before crashing.

## Trace a vote in C++

Read src/election.hpp before src/cluster.hpp. For a first election, suppose B times out first.

1. Election::tick calls persist(1, "B"). Day 2's journal writer appends the term and vote together and syncs them. B becomes a candidate with one vote. Every candidate chooses a new randomized timeout between 650 and 1150 ms.
2. broadcast builds RAFT1 REQUEST B 1 messages. Cluster::dispatch sends these UDP packets to the configured peers. The receiver checks the source port, node ID, protocol and term. These checks are for a trusted local lab. They do not authenticate messages.
3. A receives the higher term and saves it with no vote. If eligible, it saves its vote for B before sending RAFT1 GRANT A 1. A repeat request by B can receive the same answer. A different candidate in term 1 is denied.
4. B inserts A into a set. Repeated replies from A have no additional effect. Two distinct votes form a majority in this cluster. B becomes leader and immediately sends RAFT1 BEAT B 1. Later beats are scheduled every 150 ms.
5. A and C accept current or newer leader heartbeats, become followers and reset their timers. A message with a higher term makes an old leader step down. A lower-term request receives a denial carrying the newer term.
6. When B dies, Day 4 reachability probes between A and C continue. They never reset the election timer. One survivor eventually times out, campaigns in a higher term and may win the other survivor's vote.

The wire names REQUEST, GRANT and DENY implement the election exchange. BEAT is an election-only heartbeat. It does not implement log consistency checks. Full Raft also compares last log term and index before granting votes. Here every replicated log is implicitly empty. Independent Day 4 data files are never used as replicated logs.

## Why two out of three?

For N configured members, quorum is floor(N/2)+1. Two sets of that size must share at least 2 × quorum − N members. With three voters any two majorities share at least one voter. For A and B to both win term 7, a shared voter would have to vote for two different candidates in that term.

Imagine A and B vote for A. B crashes and forgets its vote, then votes for C. Now B and C could also form a majority. This is why a vote must be persisted before the grant leaves the node. A successful ACK from the Day 4 detector never counts as a vote.

A five-node group needs three votes even when two are offline. A four-node group also needs three. In a 2–2 split neither side wins a new election. Randomized retries help when connectivity permits a majority. They cannot fix a partition that prevents all majorities.

## Safety and progress

Safety means at most one elected leader per term under fixed membership, valid peer behavior and intact persistent state. Progress means the cluster eventually manages to elect someone. It needs a reachable majority and intervals of sufficiently timely communication. Election results are not guaranteed within any particular number of milliseconds.

An isolated existing leader may still call itself leader in an older term. This lab has no quorum lease or automatic resignation on missing ACKs. A majority elsewhere can elect a higher-term leader. The old one steps down on learning the higher term. VOTES is the number counted at election time, not a live reachability measure. STATUS samples different processes sequentially, so its rows can span a transition.

## Manual persistent cluster

Build with Build.cmd. Open three terminals in this directory and run one command per terminal.

    .\build\nimbus.exe raft A cluster.conf
    .\build\nimbus.exe raft B cluster.conf
    .\build\nimbus.exe raft C cluster.conf

Use a fourth terminal to run .\build\nimbus.exe cli 7101 and type RAFT, EVENTS, CLUSTER or PING. These are the only supported requests in election mode. Stop each manual process with Ctrl+C. Restart the same command to reuse its election-A.raft, election-B.raft or election-C.raft file beside cluster.conf.

Keep one fixed membership per directory. Do not mix node and raft processes on the same configuration. Never discard or roll back a voter's journal to make it start again. Storage errors stop the node. The append-only journals grow with each new term and vote. Only process crashes have been tested here.

## Interview exercises

1. A candidate receives three packets from the same peer in a five-node cluster. Does it win? It has two distinct voters including itself. It needs three.
2. C has term 8 and voted for A. B requests its vote in term 8 after C restarts. What happens? C refuses. A request in term 9 can be considered afresh.
3. Why can elections run before CLUSTER says UNREACHABLE? The two protocols have independent timeouts and purposes. Only leader beats or a granted vote refresh a follower's normal election timer.
4. Why disable SET? With no replication, the next elected leader might lack the previous leader's writes. Day 6 needs log matching, freshness checks, a commit rule and ordered application.

Read sections 5.1 and 5.2 and Figure 2 in [Ongaro and Ousterhout's Raft paper](https://raft.github.io/raft.pdf). Section 5.4 explains what changes when logs contain entries.
