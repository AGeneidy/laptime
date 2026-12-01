# Performance journal

One entry per measured state of the code, newest first. Each entry records what was
measured, on what, and under which conditions, so later entries can be compared with it.

How the numbers are produced:

- **Live run:** `scripts/run.sh 60` builds, starts Kafka, runs laptime against Binance
  for 60 seconds, then prints the latency table. On Linux it records the run with `perf`
  and also prints the hottest functions.
- **Benchmarks:** `build/laptime_bench --benchmark_repetitions=5 --benchmark_report_aggregates_only=true`,
  medians reported.

Live numbers depend on the market's message rate during the run, so compare live runs
only loosely. Benchmarks replay recorded trades and are the ones to compare closely.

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
