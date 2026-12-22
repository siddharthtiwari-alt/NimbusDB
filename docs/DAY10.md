# Day 10 | Engineering review and failure drill

## Question under test

Can a client repeat an increment after losing the response, even if the surviving copy of the receipt came from a snapshot and leadership changed?

Run `python -u day10.py` after building. The driver starts three independent C++ processes on loopback. It injects one lost reply and stops or restarts processes. The C++ nodes choose their own leaders. All files used by this drill are temporary.

## Predict each transition

1. A **quorum** is a set large enough to agree on an operation. With three fixed members, a quorum is two. Stop one follower. The leader and remaining follower commit `ONCE demo-1 INCR visits`. The lab closes the TCP connection before the client receives the result. The surviving follower shows 1. A second independent increment advances the value to 2.
2. **Compaction** replaces the applied prefix of the journal with a state image. The leader saves the counter and the command and reply associated with demo-1. Start the offline follower. Its INSTALLS counter increases to 1. Its BASE points to the snapshot boundary.
3. Stop the other follower and write a marker. The leader and the recovered follower commit it. Crash the leader, then restart the follower that missed the marker. During the brief interval with one live member there is no quorum. The recovered member has the only up-to-date surviving log. A candidate with an older log cannot earn its vote.
4. Send the same request through the C++ retry client. The original reply is 1 and the counter remains 2. Restart the old leader and verify the marker and counter on all three nodes.

**Counterexample.** If a snapshot stored only the latest counter, a new leader would see 2 but have no record of demo-1. Executing the retry would raise the counter to 3. Returning the current counter would also violate the cached-reply contract.

## Review findings

| Area | Implementation and evidence | Remaining limits |
|---|---|---|
| Durability | [WAL](../src/wal.hpp) checks lengths and CRC32. [Recovery tests](../tests/test_wal.py) distinguish incomplete tails from damaged records. | Process-kill tests do not simulate all storage or power faults. CRC32 detects accidental damage. |
| Concurrency | [Workers](../src/workers.hpp) release their queue lock before client I/O. [Tests](../tests/test_concurrency.py) cover slow peers and concurrent increments. | Four workers per node. A long disk flush can delay monitor progress. |
| Elections | [Election logic](../src/election.hpp) persists a vote and term before sending a grant. [Tests](../tests/test_election.py) cover election behavior. | The quorum uses configured membership. There is no online reconfiguration. |
| Replication | [Log matching](../src/replication.hpp) protects committed entries. A majority advances commit by counting matches on a current-term entry. [Tests](../tests/test_replication.py) exercise prior terms and conflicting suffixes. | Ordinary reads consume log space and require a majority. |
| Partitions | [Failure tests](../tests/test_partition.py) split a five-node cluster and heal it. [Receipts](../src/retry.hpp) deduplicate identified writes. | An isolated leader can retain its role label. Clients must preserve request IDs. |
| Snapshots | [Transfer tests](../tests/test_snapshot.py) cover duplicate chunks, interruption, stale data, mismatched suffixes and retained local votes. | 32 MiB image limit, synchronous capture and no receipt expiry. |
| Monitoring | [Dashboard tests](../tests/test_monitor.py) check HTTP controls, metric ranks and local agreement. | Polling can miss short events and consumes resources. Probe reachability does not establish quorum. |

## Changes after review

- Added the [combined drill](../day10.py) and [two regression tests](../tests/test_final.py). The new history test checks both pending samples and plotted data when a run begins. The previous dashboard deliberately plotted across runs, which made a new test hard to interpret alongside its own summary. The live chart now starts fresh while the completed-run table stays available.
- Enabled SO_REUSEADDR on the POSIX TCP listener for rapid restarts when old connections remain in TIME_WAIT. Windows keeps its original binding behavior. See the [Linux and Windows runs](https://github.com/siddharthtiwari-alt/NimbusDB/actions/workflows/ci.yml) for hosted verification.
- Added a [GitHub Actions workflow](../.github/workflows/ci.yml) with Windows and Linux jobs, a test timeout and read-only repository access. Continuous integration means rebuilding and testing a clean checkout on each push or pull request. A workflow file alone is not a passing CI result.

## Local verification

Windows, GCC 16.2.0 and Python 3.13.9. Copied sources into a fresh directory with spaces in its name, added the compiler to PATH and built both executables from scratch. The JavaScript syntax check passed, the two-thread lock demonstration completed, the combined drill passed and unittest reported 51 tests passing in 51.143 seconds. Timing varies by machine. The dashboard was also displayed in headless Chrome on loopback. GitHub-hosted jobs and Linux execution were not part of this local run.

```powershell
.\Build.cmd
.\build\lock_lab.exe
python -u day10.py
python -m unittest discover -s tests -v
```

Optional with Node.js installed, run `node --check web/app.js`. Node.js is only used here for a syntax check. Python serves the dashboard. The earlier [measurement file](day9-results.csv) records one sequence of local benchmark trials. The README screenshot comes from a separate run.

## Further experiments

- Compare tail latency with monitoring enabled and disabled under identical arrival rates. Measure worker queue time, monitor queue time and flush time separately.
- Record the invocation and completion of each operation, including ambiguous failures. Check small histories against a sequential counter specification. End-state agreement alone can miss incorrect intermediate reads.
- Explore background snapshots with a consistent copy of the applied map and receipts. Include capture time and temporary disk use when evaluating the trade-off.
