# Performance journal

One entry per measured state of the code, newest first. Each entry records what was
measured, on what, and under which conditions, so later entries can be compared with it.

How the numbers are produced:

- **Live run:** `scripts/run.sh 60` builds, starts Kafka, runs laptime against Binance
  for 60 seconds, then prints the latency table. On Linux it samples the run with `perf`
  and prints the hottest functions, or with `--stat` counts it instead.
- **Benchmarks:** `build/laptime_bench --benchmark_repetitions=5 --benchmark_report_aggregates_only=true`,
  medians reported.

Live numbers depend on the market's message rate during the run, so compare live runs
only loosely. Benchmarks replay recorded trades and are the ones to compare closely.

---

## 2026-12-02: The format-based encoder

**Change:** the stream encodes with `ToJsonWithFormat`, which writes straight into the
stream's buffer, instead of `ToJson`, which builds a JSON tree first. Selecting
`FormatJsonEncoderConfig` returned the old encoder by mistake; that is fixed.

**Runs:** Linux box, untuned, busy-polling on, 60 seconds each, counted with `--stat`.
Before is the run of the entry below.

| Median, µs | Before | After |
|---|---|---|
| encode | 0.8 | **0.3** |
| parse | 1.4 | 1.4 |
| enqueue | 0.4 | 0.4 |
| one message's work | 2.7 | **2.1** |
| messages ahead in the read (a count) | 16 | 31 |
| total | 75.9 | 117.9 |

| Benchmark, median of 10 | `ToJson` | `ToJsonWithFormat` |
|---|---|---|
| Time | 633 ns | 240 ns |
| Allocations per trade | 20 | 0 |

### What this shows

- **Encoding is 0.5 µs faster per message and no longer allocates.** One message's work
  fell from 2.7 µs to 2.1 µs. Parse and enqueue did not move.
- **`total` rose because the second minute was twice as bursty:** 31 messages ahead at
  the median against 16. `total` depends on the market during the run, so runs are
  compared by the per-message rows. Each message ahead now costs about 2.4 µs
  (its work plus the stretch between messages), against 3.0 µs.
- **A price or quantity with no fraction is written without `.0`:** `74498`, not
  `74498.0`.

---

## 2026-12-02: Where a message's time goes

**Change:** the latency table now splits one message's work into parse, encode and
enqueue, and adds two rows that explain `total`: the stretch between two messages of the
same read, and how many messages of the read were handled before each one.
`scripts/run.sh --stat` counts the run with `perf stat` instead of sampling it.

**Run:** Linux box, untuned, busy-polling on, 60 seconds, counted with `--stat` (not
sampled). 2,484 messages in 179 socket reads, all delivered to Kafka.

Per-message latency in µs, steady clock.

| Stage | count | min | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| read + TLS (wake → read) | 179 | 2.6 | 8.5 | 17.1 | 19.0 | 36.0 | 42.7 |
| decode (read → t0) | 179 | 0.3 | 0.3 | 0.6 | 0.8 | 1.5 | 2.0 |
| one message's work (t0 → t1) | 2,484 | 2.5 | 2.7 | 4.4 | 6.7 | 18.4 | 91.6 |
| — parse | 2,484 | 1.3 | 1.4 | 2.3 | 2.7 | 5.2 | 79.8 |
| — encode | 2,484 | 0.8 | 0.8 | 1.3 | 1.5 | 2.5 | 7.7 |
| — enqueue | 2,484 | 0.3 | 0.4 | 0.9 | 2.6 | 11.3 | 43.2 |
| between messages (t1 → next t0) | 2,305 | 0.3 | 0.3 | 0.4 | 0.5 | 0.7 | 2.2 |
| total (wake → t1) | 2,484 | 5.6 | 75.9 | 171.0 | 211.7 | 428.4 | 519.2 |
| messages ahead in the read (a count) | 2,484 | 0 | 16 | 44 | 59 | 104 | 128 |

### What this shows

- **`total` is large because messages queue.** They arrive in bursts: the median message
  has 16 others of the same read ahead of it, one in ten has 44 or more, and the largest
  read held 129. Each one ahead costs its own work plus the stretch between messages. At
  the medians, 8.5 + 0.3 + 16 × (2.7 + 0.3) + 2.7 ≈ 60 µs of the 75.9 µs median `total`.
  The largest `total`, 519 µs, is a message at the back of a read of over a hundred.
- **IXWebSocket hands over the next message in 0.3 µs.** The queue is made of laptime's
  own work, not of the library.
- **Parsing is the largest part of a message's work:** 1.4 µs of 2.7 µs (52%), then
  encoding at 0.8 µs (30%) and the Kafka enqueue at 0.4 µs (15%).
- **The enqueue has the longest tail:** its p99 is 11.3 µs, 28 times its median, against
  5.2 µs for parse and 2.5 µs for encode.
- **The micro-benchmarks agree with the live per-step times:** parse 1.24 µs against
  1.4 µs live, encode 0.63 µs against 0.8 µs, both together 1.95 µs against 2.2 µs
  (`BM_Parse`, `BM_ToJson`, `BM_ParseAndEncode`, medians of 5, same day). They measure one
  message at a time, so they cannot show the queue.

---

## 2026-12-01: Busy-polling the socket

**Change:** the IXWebSocket patch makes the socket thread call `poll()` with a timeout of 0
once the connection is open, so it spins instead of sleeping until data arrives.
`LAPTIME_BUSY_POLL=0` in the environment turns it off. Everything else is the code of the
baseline entry below.

**Machines and conditions:** as in the baseline. Neither machine is tuned, so the spinning
thread shares its core with everything else.

**Runs:** 60 seconds each, busy-polling on, Mac at 10:56 and Linux at 10:57. Compared with
the two busy-poll-off runs of the same code that morning (the baseline at 10:18/10:19, and
a repeat at 10:48/10:49), shown as a range.

### Medians, µs

| Stage | Mac, off | Mac, on | Linux, off | Linux, on |
|---|---|---|---|---|
| read + TLS (wake → read) | 161.3 – 201.8 | **18.8** | 86.1 – 107.4 | **17.3** |
| decode (read → t0) | 10.2 – 10.4 | **0.5** | 6.5 – 6.7 | **0.7** |
| parse, encode, enqueue (t0 → t1) | 19.0 – 19.2 | **2.9** | 5.5 – 9.8 | **3.2** |
| total (wake → t1) | 837.1 – 880.3 | **141.0** | 766.1 – 798.3 | **187.7** |

### p99, µs

| Stage | Mac, off | Mac, on | Linux, off | Linux, on |
|---|---|---|---|---|
| read + TLS | 302.5 – 725.5 | **249.7** | 218.1 – 297.4 | **67.3** |
| parse, encode, enqueue | 187.5 – 190.3 | **41.2** | 129.7 – 147.5 | **34.2** |
| total | 4666.4 – 5326.8 | **624.7** | 1964.7 – 1977.4 | **781.1** |

Messages: Mac 1,961 in 163 reads (about 12 per read), Linux 4,160 in 186 reads (about 22
per read). All delivered to Kafka on both.

### Full tables, busy-polling on

**Mac:**

| Stage | count | min | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| read + TLS (wake → read) | 163 | 3.0 | 18.8 | 64.9 | 79.7 | 249.7 | 395.0 |
| decode (read → t0) | 163 | 0.2 | 0.5 | 3.2 | 4.8 | 47.1 | 65.2 |
| parse, encode, enqueue (t0 → t1) | 1,961 | 2.7 | 2.9 | 5.1 | 9.5 | 41.2 | 1084.9 |
| total (wake → t1) | 1,961 | 6.5 | 141.0 | 338.3 | 419.9 | 624.7 | 1399.8 |

**Linux:**

| Stage | count | min | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| read + TLS (wake → read) | 186 | 4.0 | 17.3 | 32.5 | 37.9 | 67.3 | 108.4 |
| decode (read → t0) | 186 | 0.3 | 0.7 | 2.2 | 2.8 | 6.4 | 8.2 |
| parse, encode, enqueue (t0 → t1) | 4,160 | 3.1 | 3.2 | 4.1 | 6.6 | 34.2 | 111.9 |
| total (wake → t1) | 4,160 | 7.6 | 187.7 | 482.4 | 579.9 | 781.1 | 941.8 |

### Hottest functions on Linux (`perf`, own time)

The socket thread now spends almost all of its time in the polling loop: entering and
leaving the kernel (`entry_SYSRETQ_unsafe_stack` 26.6%, `entry_SYSCALL_64`,
`do_syscall_64`), the kernel's poll (`do_sys_poll` 9.9%, `do_poll` 6.9%, `sock_poll` 4.3%,
`tcp_poll` 3.0%) and IXWebSocket's own `poll()` wrappers. That is waiting, not work. The
JSON functions of the baseline are still there, below this.

### What this shows

- **Every stage got faster on both machines, not only the read.** read + TLS fell 5 to
  10 times, but decode and laptime's own work fell too: per-message work went from about
  19 µs to 2.9 µs on the Mac and from 5.5–9.8 µs to 3.2 µs on Linux. A thread that never
  sleeps keeps its core awake at full speed and its data in cache. The live per-message
  work is now close to the replay benchmark (2.06 µs on Linux, 2.62 µs on the Mac).
- **The Mac gained the most.** With the thread sleeping, the Mac was much slower than
  Linux; with it spinning, the two are close, and the Mac's medians are slightly lower.
  macOS appears to put an idle thread's core into a deeper or slower state than this
  untuned Linux box does.
- **Linux keeps the shorter tail on the read:** read + TLS p99 is 67.3 µs against
  249.7 µs on the Mac.
- **`total` is still far larger than its parts:** on Linux, 17.3 + 0.7 + 3.2 µs against a
  median `total` of 187.7 µs, with about 22 messages per read. Still unexplained.
- **The cost:** one CPU core at 100% for as long as laptime runs.

---

## 2026-12-01: Baseline on the Mac and on the Linux box

Measurement moves from the Mac to a Linux machine from this entry on. Development stays
on the Mac. The reason is tooling: Linux has `perf`, and it allows pinning threads,
isolating cores and fixing the CPU speed, none of which macOS offers. This entry measures
the same code on both machines within a few minutes, so the move has a reference point.
Later entries are Linux only.

**Code:** `94ca3bb` plus `#include <format>` in `src/encoders/json/trade_json.cc` (needed
to build with GCC). JSON parsing and encoding with nlohmann/json. The socket thread sleeps
in `poll()`.

| | Mac | Linux box |
|---|---|---|
| CPU | Apple M2, 8 cores | AMD Ryzen 9 270, 8 cores, 16 threads, up to 5.26 GHz |
| Memory | 8 GB | 32 GB (30 GiB usable; part goes to the integrated GPU) |
| OS | macOS 15.3 | Linux 7.0.0-44 |
| Compiler | Apple clang 17.0.0 | GCC 15.2.0 |
| CMake | 4.4.3 | 4.2.3 |
| Build | Release | Release, with `-fno-omit-frame-pointer` for `perf` |
| Profiler | none | `perf` |

**Conditions:** neither machine is tuned. On Linux the governor is `powersave`, boost is
on, no cores are isolated and nothing is pinned. Both runs used Kafka 4.3.1 in Docker on
the same machine as laptime.

### Live run, 60 seconds each, binance-btcusdt

Per-message latency in µs, steady clock. The Mac ran at 10:18 and Linux at 10:19.

**Mac:** 2,089 messages in 110 socket reads (about 19 per read), all delivered to Kafka.

| Stage | count | min | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| read + TLS (wake → read) | 110 | 35.7 | 161.3 | 262.5 | 275.0 | 302.5 | 317.6 |
| decode (read → t0) | 110 | 1.3 | 10.2 | 18.5 | 25.0 | 49.8 | 51.8 |
| parse, encode, enqueue (t0 → t1) | 2,089 | 7.5 | 19.0 | 25.1 | 54.5 | 187.5 | 454.7 |
| total (wake → t1) | 2,089 | 63.0 | 880.3 | 3050.8 | 3824.8 | 5326.8 | 5604.5 |

**Linux:** 3,279 messages in 100 socket reads (about 33 per read), all delivered to Kafka.

| Stage | count | min | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| read + TLS (wake → read) | 100 | 10.2 | 86.1 | 144.7 | 172.8 | 218.1 | 272.2 |
| decode (read → t0) | 100 | 0.3 | 6.7 | 7.2 | 7.8 | 9.9 | 43.2 |
| parse, encode, enqueue (t0 → t1) | 3,279 | 3.1 | 5.5 | 13.9 | 22.0 | 129.7 | 299.7 |
| total (wake → t1) | 3,279 | 13.8 | 766.1 | 1490.3 | 1653.3 | 1964.7 | 2172.4 |

A Linux run ten minutes earlier gave medians of 86.8, 6.1, 6.1 and 748.0 for the four
rows, so the live medians repeated within about 10%.

### Benchmarks (medians of 5)

| Benchmark | Mac | Linux | Mac ÷ Linux |
|---|---|---|---|
| `BM_SteadyNanos` | 15.0 ns | 17.0 ns | 0.88 |
| `BM_RecordSample` (10,000 samples) | 3,891 ns | 6,327 ns | 0.61 |
| `BM_Parse` | 1,461 ns, 25 allocations | 1,218 ns, 26 allocations | 1.20 |
| `BM_ToJson` | 1,094 ns, 19 allocations | 625 ns, 20 allocations | 1.75 |
| `BM_ToJsonWithFormat` | 292 ns, 2 allocations | 243 ns, 0 allocations | 1.20 |
| `BM_ParseAndEncode` | 2,596 ns, 44 allocations | 2,007 ns, 46 allocations | 1.29 |
| `BM_ReplayStream`, per trade | 2.62 µs | 2.06 µs | 1.27 |

Allocations are per trade. On Linux, Google Benchmark warned that CPU scaling is enabled.
On the Mac it could not set thread affinity.

### Hottest functions in the Linux live run (`perf`, own time)

| Share | Thread | Function |
|---|---|---|
| 6.50% | socket | `std::string::push_back(char)` |
| 3.39% | socket | `nlohmann::detail::lexer::scan()` |
| 2.46% | socket | `nlohmann::detail::lexer::get()` |
| 2.27% | socket | `memmove` |
| 2.27% | socket | `nlohmann::detail::parser::sax_parse_internal()` |
| 2.11% | Kafka broker | `rd_buf_write` |
| 1.72% | socket | `nlohmann::detail::serializer::dump_escaped()` |
| 1.72% | socket | `memcmp` |
| 1.69% | socket | clock read (vDSO) |
| 1.36% | socket | `nlohmann::detail::serializer::dump()` |

No single function dominates. Most of the list is nlohmann/json parsing and encoding.

### What this shows

- **The hot path is about 1.2 to 1.3 times faster on the Linux box** in the benchmarks
  (parse and encode together: 2,007 ns against 2,596 ns), and `ToJson` is 1.75 times
  faster. The Mac is faster on the clock read and on recording samples.
- **Live, the gap is larger.** Per-message work is 5.5 µs at the median on Linux against
  19.0 µs on the Mac, and read + TLS is 86.1 µs against 161.3 µs. The benchmarks do not
  explain a 3.5 times gap in per-message work; the Kafka hand-off and scheduling on each
  system are the candidates, not yet measured.
- **Tails are shorter on Linux:** `total` p99 is 1,965 µs against 5,327 µs.
- **JSON is the cost of the hot path on both machines:** parsing and encoding account
  for nearly all of the per-trade time, with 44 to 46 allocations.
- **The format-based encoder allocates on the Mac but not on Linux:** 2 allocations per
  trade with Apple's standard library, 0 with GCC's.
- **`total` is far larger than its parts on both machines.** On Linux, read + TLS, decode
  and one message's work sum to about 98 µs at the median against a `total` of 766 µs;
  on the Mac, about 190 µs against 880 µs. Waiting behind earlier messages of the same
  read explains only part of it. Unexplained so far.

### Next

1. Switch the stream to the format-based encoder.
2. Parse without building a tree and without allocating.
3. Find where the rest of `total` goes: record each message's position in its read.
4. Tune the Linux box (performance governor, isolated cores, pinning) and re-measure.
5. Busy-poll the socket (separate change) and re-measure.
