# Day 7 · Five live nodes, two leaders, one commit path

Run Day7.cmd or python -u day7.py --interactive. All five processes stay alive throughout the split. Their journals live in a temporary folder. The Python launcher configures the experiment, while C++ elects leaders, filters packets, replicates entries, handles retries and applies commits.

## Predict before you run

Suppose C leads term 1, A and C are cut off from B, D and E, and visits starts at 1. All three on the right can still exchange messages. How many votes does each side need? The denominator stays five. A majority requires three. The right side can elect a new leader. C can still describe itself as leader in the old term because higher-term messages cannot reach it.

A dangerous split-brain would allow both groups to commit incompatible histories. Here there are two local leadership claims. Only one side can form a majority. C can save a tentative SET visits 999 and even copy it to A. Neither can apply it until it is committed. When the partition heals, the higher-term leader repairs the conflicting suffix. In the lab the committed value stays 2.

## Drive it yourself

After the scripted run, enter STATUS. Choose the current leader and any other node for the minority. The following example assumes C leads and B becomes the next leader. Substitute actual IDs from STATUS. Allow about two seconds after SPLIT for an election.

    STATUS
    SPLIT AC
    STATUS
    B ONCE phone-003 INCR visits
    C LOCAL GET visits
    C GET visits
    C SET visits 999
    C RAFT
    C LAB STATS
    HEAL
    STATUS
    RETRY ONCE phone-003 INCR visits

The regular GET on C should time out. LOCAL GET reads only its last applied state and can return an older value. The retry must preserve both the ID and the original command. If you repeat this exercise, use a new ID for the next logical increment.

Use NET 35 7 to delay each node's outgoing packets by 35 ms and drop every seventh eligible packet. NET 0 0 turns off delay and periodic loss. HEAL removes all blocks, delay, loss and armed reply faults. Statistics are cumulative and queued packets are discarded on link changes. Type QUIT to stop.

For a single-node rule use A LAB BLOCK B C to block outgoing A-to-B and A-to-C packets. The lab's SPLIT command installs complementary rules on all five nodes. A LAB NET 50 0 applies delay only on A. A LAB LOSE phone-004 arms a one-shot fault after a successful ONCE operation with that ID. These controls exist only in lab mode and change no OS network settings. A blocked node's TCP control port still answers. A real network partition could also separate clients from servers.

## Reason about CAP with a single key

Consistency here means linearizability. Each successful operation should appear to occur at a single instant between invocation and completion. If a write completes before a read starts and there is no later write, a linearizable read must see the new value.

Availability in the CAP result requires every request to a nonfailed node to eventually obtain a valid response for the requested operation. PONG proves a process can answer a diagnostic. It cannot satisfy a GET or SET. Returning an error or suggesting an unreachable leader does not satisfy this guarantee.

Partition tolerance models the possibility of messages between groups being lost for an arbitrarily long time. It is a condition to reason under. Imagine two worlds seen from C. In one B has just committed an increment. In the other B has done nothing. C receives no packets in either world. It cannot distinguish the worlds and cannot guarantee the correct fresh value in both. This is why ordinary GET uses the replicated log and the isolated side loses availability. LOCAL GET explicitly accepts weaker semantics for inspection. This experiment illustrates the CAP trade-off, not a proof that this implementation is linearizable under every fault.

## What the client cannot know

A request can disappear before execution, or a response can disappear after execution. Both look like a missing answer. Repeating INCR without protection could increment twice.

1. The client chooses one unique logical ID before the first attempt and saves the exact request. Example: ONCE phone-001 INCR visits.
2. The leader replicates the complete request including its ID. A retry can occupy another log position.
3. At apply time each node checks receipts. An unseen ID executes once and stores the exact command and reply. An identical repeat returns the old reply. A reused ID with different command bytes returns an error.
4. A crash destroys the in-memory receipts. Replaying the committed journal rebuilds the map and receipts in the same order.
5. The C++ retry client tries supplied loopback ports with bounded rounds and increasing delays. It retries transport failures and selected transient responses. A budget expiry is still ambiguous. Preserve the same request. Exit codes are 0 for a successful result, 1 for a terminal error and 2 for an uncertain outcome.

Try this with ordinary replica nodes A, B and C on ports 7101 through 7103 from Day 6.

    .\build\nimbus.exe retry 7101,7102,7103 "ONCE laptop-001 INCR visits"

The client expects endpoints from one cluster. It does not generate or persist IDs for you. Use globally unique IDs across clients. Use a different ID for each intended write. ONCE supports SET, DEL and INCR. Plain commands retain their earlier behavior. A repeated request still needs a reachable quorum. The ten-second retry budget is checked between attempts, not a hard deadline for an in-flight socket.

These semantics give at-most-once application per retained ID for this state machine. There is no guarantee of delivery or of exactly-once external side effects. Journals and receipt maps are unbounded. Any future snapshot must preserve the receipts alongside the database. Never roll older binaries back onto journals containing ONCE entries.

## Read the code

* src/faults.hpp filters outbound UDP packets. A bounded queue holds delayed packets without sleeping on the Raft thread. Client response loss is a separate TCP fault.
* src/cluster.hpp sends all heartbeats and election messages through that filter and drains delayed packets. src/workers.hpp can close a connection after a committed success.
* src/retry.hpp parses IDs and records deterministic replies. src/replication.hpp calls it only for committed operations. src/main.cpp implements the retry loop.
* tests/test_partition.py checks the 3–2 split, restart recovery, duplicate concurrency, delay/loss and isolation of the lab controls.

Further reading: [Gilbert and Lynch on the CAP theorem](https://groups.csail.mit.edu/tds/papers/Gilbert/Brewer2.pdf) and [Raft section 8 on client interaction](https://raft.github.io/raft.pdf).
