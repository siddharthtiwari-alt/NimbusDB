# Day 9 | Monitoring a three-node Raft cluster

Run Build.cmd after upgrading, then Day9.cmd. Keep the terminal open. The browser connects to a randomly assigned port on 127.0.0.1. A 30-second, four-client test starts automatically. Stop test ends traffic after pending operations return. Ctrl+C in the terminal shuts down the cluster and removes the disposable journals. Export CSV before closing the server. Closing a browser tab leaves the server running.

## 1. Follow a single request

Imagine 16 people pressing a button that adds one to the same counter. Each client waits for its answer before pressing again. This is a **closed-loop** load test.

```text
Python client → new TCP connection → leader's socket queue → C++ worker
   ↑                                                       ↓
   └──── VALUE n ← apply committed entry ← quorum ← Raft replication
```

Each run uses a fresh key. Clients time the whole INCR round trip on a monotonic clock using perf_counter_ns(). Dividing nanoseconds by 1,000,000 gives milliseconds. This includes connection setup, scheduling, waiting, disk flushes, consensus and the response. The timer cannot tell us which component took longest.

The harness pins requests to the starting leader. Failed requests are counted separately without a retry because an ambiguous timeout might already have incremented the counter. After traffic drains, the test waits for equal applied indexes, checks replies are exactly 1 through N in any order and asks every node for its local counter. Green verification covers this workload only. It is not a proof of linearizability for arbitrary histories.

## 2. Calculate the metrics by hand

Throughput = successful responses / elapsed wall time. Concurrent clients overlap, so adding their latencies would count some time repeatedly. The clock starts when the workers meet at a barrier and includes draining the last requests. A nominal 30-second run can take slightly longer.

Latency measures the duration of one request. Sort successful latencies and select the value at one-based rank ceil(p × N / 100). For 100 observations, P50 selects item 50, P95 selects 95 and P99 selects 99. P99 describes a threshold, while the maximum describes the worst observation. With only 20 observations P99 is the maximum, which makes short windows noisy.

Try sorting these ten values in milliseconds.

```text
1  2  2  3  4  4  5  6  9  90
```

The nearest-rank P50 is 4 ms. P95 and P99 are both 90 ms. The mean is 12.6 ms. Each answers a different question.

**Why not average chart percentiles?** Suppose one second has 100 writes at 1 ms and the next has one at 101 ms. The two P99s average to 51 ms. The combined P99 is item 100 of 101, still 1 ms. The dashboard cards use all successful samples from the run. The charts reset on a new run and recompute each one-second bucket independently. Idle seconds have zero throughput and a gap for latency. If failures rise, inspect them alongside percentiles because failed requests are excluded.

## 3. Read the evidence

Run `python -u day9.py --bench` for three 30-second tests on a fresh cluster. That command writes build/day9.csv. [The saved Windows run](day9-results.csv) used one laptop, loopback TCP, three C++ processes, Python clients and live one-second probes. Each row is one trial without a separate warm-up.

| Clients | Successes | Errors | Elapsed s | Writes/s | P50 ms | P95 ms | P99 ms | Highest sampled queue |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1243 | 0 | 30.037 | 41.38 | 31.233 | 40.906 | 60.598 | 0 |
| 4 | 4742 | 0 | 30.012 | 158.00 | 19.032 | 51.853 | 57.323 | 1 |
| 16 | 10572 | 0 | 30.045 | 351.87 | 44.817 | 50.760 | 54.104 | 12 |

At 16 clients, 10572 / 30.045 gives roughly 352 successful writes per second. All three checks passed. At 4 clients the typical write finished faster. At 16 clients more writes completed per second. The P99 ordering varied from the median ordering. Avoid claiming a universal winner or maximum capacity from three runs. Repeat in different orders before drawing performance conclusions.

The C++ monitor waits up to 25 ms for UDP activity between iterations in cluster.hpp. Extra traffic might wake it sooner. This is a hypothesis for the single-client result. Instrument the time spent waiting for the monitor before claiming causation.

## 4. Use observability to investigate

Observability means using external signals to infer what is happening inside the system.

- **Metrics** quantify behavior. Check rate, latency, errors and queue depth together. The busy count measures worker threads inside cluster submission. A 4/4 reading means all four are busy. The queue can hold 16 accepted connections. RAFT itself needs a worker, so the reported busy count can miss full saturation. Probe traffic can also affect the queue. The CSV peak is the largest sampled depth across replicas during the run.
- **Events** record context. Activity shows observed term and role changes plus run outcomes. One-second sampling can miss brief transitions. Stale data is labelled when probes fall behind. Reachability alone does not establish a working quorum.
- **Traces** connect timed stages of one request. This version measures end-to-end client latency. Detailed distributed tracing remains future work.

A rising queue with rising latency suggests waiting. A leader's COMMIT ahead of a follower's APPLIED can suggest replication delay. Check again across several samples because probes reach the three nodes at slightly different times.

## 5. Read the implementation

1. [workers.hpp](../src/workers.hpp) exposes queue and worker metrics under a mutex. The lock is released during Raft submission.
2. [day9.py](../day9.py) contains metrics(), the barrier, sample windows and verification. The timed workload excludes RAFT probes and final LOCAL GET commands.
3. [dashboard.py](../dashboard.py) serves local assets, JSON and CSV. Load controls use an allowlist and same-origin checks. No third-party services are used.
4. [app.js](../web/app.js) polls state and draws the two charts. Only the last 60 buckets and 50 summaries are retained. Raw samples stay in memory for the current or latest run.
5. [test_monitor.py](../tests/test_monitor.py) tests rank calculations and exercises the real cluster via HTTP.

**Interview exercise.** Why can a system show zero errors yet feel slow? A client can spend most of its time queued and still finish before its deadline. Closed-loop clients also issue fewer requests during a stall. A fixed-arrival-rate experiment would expose different overload behavior.
