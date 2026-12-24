# Benchmarks

**Headline:** with 16 clients, 3 replica groups of 3 servers sustain a median of **261 operations per second** in reliable mode and **187.9** with about 28% of RPCs failing. The highest reliable median was 268.6, at 64 clients. When one server is killed its group keeps completing operations, but for the remaining 20 s of the run it is 23 to 34% slower and its median latency rises from about 40 to 50 ms to 210 to 230 ms.

Throughput is limited by a fixed 10 ms wait in the replication layer, not by the CPU (see "What limits throughput").

## Setup

| | |
|---|---|
| CPU | Intel Core Ultra 7 265U, 7 cores / 14 threads visible to WSL |
| RAM | 7.5 GiB visible to WSL |
| OS | WSL2 2.5.10.0, Linux 6.6.87.2-microsoft-standard-WSL2 |
| Go | 1.25.3 (selected by `go.mod`), default optimisation, `GOMAXPROCS` 14 |

- 3 replica groups of 3 servers, 3 shard masters, 16 shards split 5/6/5 and settled before timing.
- All servers and clients share one process on one machine and talk over Unix sockets. There is no real network and no disk.
- Each client sends one operation at a time: 50% Get, 25% Put, 25% Append on 512 random keys.
- Every throughput, recovery and profile run checks its data. About 1 in 8 appends goes to a key that only one client writes; each of those must be present exactly once and in order, read through a client and from every live replica. Shared keys are checked for malformed values and for duplicate or out-of-order appends, which would not catch a lost one. All runs passed.
- Cells are median (min to max) of 5 runs. WSL timings can be noisy. A light Docker stack was running in the background, and the load average was 4.4 (on 14 threads) when the run started, just after another benchmark had ended.

## How to rerun

```bash
bench/run_all.sh                 # about 26 minutes; needs an empty bench/results/
bench/run_tests.sh               # the tests, with and without -race
python3 bench/summarize.py       # the tables, including per-operation latency
```

The benchmarks are Go `Benchmark` functions in `shardkv/bench_test.go`, so plain `go test` still runs only the tests. Raw rows are in `bench/results/*.csv` and the CPU profile in `bench/results/cpu_profile_*.txt`.

## Throughput and latency (20 s runs)

| Mode | Clients | Operations/s | p50 ms | p99 ms |
|---|---|---|---|---|
| Reliable | 1 | 93.8 (93.7 to 94.0) | 10.6 (10.6 to 10.6) | 11.5 (11.4 to 11.6) |
| Reliable | 4 | 214.9 (213.4 to 218.8) | 20.3 (20.2 to 20.4) | 42.5 (42.4 to 42.6) |
| Reliable | 16 | 261.4 (256.1 to 264.8) | 52.9 (43.5 to 53.4) | 158.8 (157.7 to 160.2) |
| Reliable | 64 | 268.6 (263.4 to 271.2) | 105.5 (74.0 to 191.8) | 656.3 (647.9 to 667.0) |
| Unreliable | 16 | 187.9 (185.8 to 194.9) | 53.7 (52.9 to 61.9) | 312.4 (287.9 to 333.6) |

Get, Put and Append have nearly the same latency, because all three go through the Paxos log.

## Unreliable mode

The servers drop 10% of requests, and 20% of the replies to the rest. Measured over 100,000 RPCs, **28.1%** failed: 10.1% lost requests and 18.1% lost replies (each rounded separately). This applies to Paxos traffic between replicas as well as to client requests, but not to the shard masters. It is loss per RPC connection, not per network packet.

## Killing one server

30 s runs with 16 clients; one server of one group is killed at 10 s. There is no leader, but clients always try a group's servers in the same order, so the first server does all the work while it is alive. "Control" kills nothing.

| Killed | Longest gap before, ms | Longest gap after, ms | Group ops/s before | Group ops/s after | Recovered |
|---|---|---|---|---|---|
| The server clients try first | 63.7 (51.2 to 84.4) | 72.4 (71.8 to 72.7) | 86.3 (79.8 to 88.8) | 61.5 (60.6 to 62.3) | 0 of 5 |
| A server clients do not use first | 64.9 (53.6 to 75.4) | 72.0 (70.9 to 73.5) | 87.5 (83.8 to 90.2) | 58.0 (58.0 to 59.3) | 0 of 5 |
| Control | 75.0 (64.5 to 107.2) | 63.3 (63.0 to 85.0) | 86.7 (82.4 to 89.1) | 88.1 (85.3 to 89.0) | 5 of 5 |

- *Gap* is the longest time without a completed operation in that group. The gap after a kill is close to the gaps in normal running, so it shows that service continues, not a measurable failover time.
- *Recovered* means throughput returned to within 10% of the earlier mean, over both the next 0.5 s and the next 3 s. It never did in the 20 s after a kill.
- *Single operations get much slower.* Median latency in the group went from 42 to 212 ms when the first server was killed, and from 53 to 231 ms when another was (control: 42 and 42 ms). The slowest operation took 384 ms after a kill, against 171 ms before one. The slowest already in flight at a kill took 326 ms.
- The kill is a clean shutdown inside the process, so new connections fail at once. A machine crash or network timeout was not tested.

The lasting slowdown comes from `rsmLoop` in `paxosrsm/server_impl.go`, which usually starts two competing proposals for the same log slot. With three live servers one of them still wins; with two, both can fail and back off.

## What limits throughput

Each server handles its operations one at a time (`rsmLoop`). After proposing, it waits in `waitForDecision`, which first sleeps 10 ms and then doubles. That limits a server to about 100 operations per second, and clients send all of a group's work to its first server, so three groups reach about 300 at most.

The CPU profile agrees. During the 16-client runs the whole process, servers and clients together, used about 0.7 of one core. Top 5 functions by their own time (`go tool pprof`, 5 runs merged):

| Function | Share of CPU samples |
|---|---|
| `syscall.Syscall6` (socket I/O) | 23.4% |
| `runtime.futex` (goroutines sleeping and waking) | 19.4% |
| `runtime.nextFreeFast` (allocation) | 1.8% |
| `runtime.memclrNoHeapPointers` | 1.7% |
| `runtime.procyield` | 1.4% |

Including the functions they call, 31% of the time is `gob` decoding. `common.Call` opens a new connection for every RPC, so the decoders are rebuilt each time.

## Tests

One run of each package with and without `-race` (`bench/results/tests_*.csv`):

| Package | Test | Without `-race` | With `-race` |
|---|---|---|---|
| shardmaster | TestBasic | Pass, 6.9 s | Pass, 6.9 s |
| shardmaster | TestUnreliable | Pass, 0.8 s | Pass, 0.9 s |
| shardkv | TestJoinUnreachableGroup | Pass, 2.4 s | Pass, 2.5 s |
| shardkv | TestBasic | Pass, 2.4 s | Pass, 2.4 s |
| shardkv | TestMove | Pass, 11.0 s | Pass, 11.0 s |
| shardkv | TestLimp | Pass, 4.6 s | Pass, 4.3 s |
| shardkv | TestConcurrent | Pass, 1.3 s | Fail, 14 data races reported, all in the test file |
| shardkv | TestConcurrentUnreliable | Pass, 1.7 s | Pass, 2.0 s |

- The data races are goroutines in the test sharing one random number generator (`shardkv/shardkv_test.go:330`). None involves the server code. `TestConcurrentUnreliable` runs the same code, so it can fail the same way in another run.
- `TestJoinUnreachableGroup` covers a fix made along with these benchmarks: joining a group with no running servers used to block forever. The performance numbers above were recorded before that fix, which only affects `Join`, `Leave` and `Move`. Five alternating 16-client runs of each version gave medians of 263.8 (before) and 261.3 (after) operations per second.

