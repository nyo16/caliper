# Benchmarks

Every published claim about the relative cost of BEAM metrics libraries is
anecdotal. These three scripts are a reproducible harness: same metric set,
same payload, same machine, numbers you can re-measure.

```sh
mix run bench/observe.exs                                  # per-event cost
BENCH_PARALLEL=4 mix run bench/observe.exs                 # 4 concurrent writers
BENCH_PARALLEL=schedulers mix run bench/observe.exs         # one writer per scheduler
BENCH_CARDINALITY=100 mix run bench/observe.exs             # one input only
mix run bench/scrape.exs                                   # export cost
mix run bench/histogram.exs                                # distribution storage, no telemetry
```

`BENCH_PARALLEL` is a Benchee `parallel:` setting: `n` processes run the same
job for the whole measurement window, so the reported ips is aggregate
throughput under contention, not single-process latency.
`BENCH_CARDINALITY` filters the inputs (`1,100,10000` for `observe`,
`100,1000,10000` for `scrape`).

## Method

`bench/observe.exs` gives all six storage backends the identical metric set —
**2 counters, 1 sum, 1 gauge/last_value, 2 distributions, 3 tags, one event** —
and drives each with the same precomputed measurement and metadata maps.

The only thing that differs per scenario is the event *name*. All of these
libraries attach to `:telemetry` by event name, so a shared name would make
every `execute/3` drive all six backends at once; distinct names keep the
scenarios independent while the payload stays byte-identical.

Scenarios:

| Scenario | What it measures |
| --- | --- |
| `baseline` | picking the payload out of a tuple and nothing else — subtract it |
| `caliper telemetry (dynamic tags, sparse)` | tags with no declared domain: one ETS `lookup_element` per metric |
| `caliper telemetry (enumerated tags)` | tags with `values:`: dense slab where the product fits, sparse otherwise |
| `caliper hoisted handles` | six `Caliper.Handle`s resolved once, kept in state, recorded directly |
| `peep (Storage.ETS)` / `peep (Storage.Striped)` | Peep's two storage backends |
| `telemetry_metrics_prometheus_core` | TMPC, with the explicit `le` buckets it requires |

Caliper chooses dense or sparse storage per metric at registration: above
`Caliper.Metric.max_dense_size/0` (4096 cells, counting the per-tag `__other__`
slot) the cartesian product is not materialized and the metric uses the sparse
path. The script prints which path each input actually got, so the table below
reports storage as measured rather than as declared.

Three caveats worth stating rather than hiding:

* Histograms are never dense — a slab of 500-slot arrays over a full cartesian
  product would allocate series nobody touches — so 2 of the 6 metrics take the
  sparse path in every Caliper scenario.
* TMPC appends one ETS row per distribution observation and aggregates only at
  scrape time, so its table grows without bound during a run. The script drains
  it after each scenario.
* Benchee's memory column is the per-iteration allocation of the whole scenario
  function, baseline included.

## Machine

Everything below was measured on this machine, 2025-12-25, benchee 1.4,
peep 4.0, telemetry_metrics_prometheus_core 1.2.

```
macOS 27.0.1 (26A434), Apple M1 Max, 64 GiB
:erlang.system_info/1
  otp_release          "29"            version              "17.1.3"
  system_architecture  "aarch64-apple-darwin27.0.0"
  emu_flavor           :jit            build_type           :opt
  schedulers           10              schedulers_online    10
  dirty_cpu_schedulers 10              logical_processors   10
  wordsize             8               smp_support          true
Elixir 1.21.0-rc.0
```

## Results: per-event cost (`bench/observe.exs`)

Six metrics recorded per iteration. **Median** is the honest column at this
scale — the distributions are heavily right-skewed by scheduler preemption, and
`deviation` runs into the thousands of percent for every library measured.

### parallel: 1

| Scenario | 1 series | 100 series | 10 000 series |
| --- | --- | --- | --- |
| baseline (subtract) | 0.042 µs | 0.042 µs | 0.083 µs |
| caliper hoisted handles | **0.29 µs** | **0.29 µs** | **0.67 µs** |
| caliper telemetry (enumerated tags) | **0.92 µs** | **1.46 µs** | 2.46 µs |
| caliper telemetry (dynamic tags) | 1.21 µs | 1.29 µs | 2.50 µs |
| peep (Storage.ETS) | 1.50 µs | 1.67 µs | 2.58 µs |
| peep (Storage.Striped) | 1.54 µs | 1.79 µs | 2.88 µs |
| telemetry_metrics_prometheus_core | 1.83 µs | 1.79 µs | 2.42 µs |

Aggregate throughput (ips) for the same runs: at 1 series, handles 3.06 M,
enumerated 1.00 M, dynamic 0.78 M, peep ETS 0.61 M, peep striped 0.60 M,
TMPC 0.42 M.

### parallel: 4

| Scenario | 1 series | 100 series | 10 000 series |
| --- | --- | --- | --- |
| caliper hoisted handles | **1.21 µs** | **0.42 µs** | **1.08 µs** |
| caliper telemetry (enumerated tags) | 2.33 µs | 1.79 µs | 3.38 µs |
| caliper telemetry (dynamic tags) | 3.00 µs | 2.17 µs | 4.13 µs |
| peep (Storage.ETS) | 2.63 µs | 2.50 µs | 3.63 µs |
| peep (Storage.Striped) | 1.75 µs | 1.88 µs | 3.38 µs |
| telemetry_metrics_prometheus_core | 5.38 µs | 2.17 µs | 2.79 µs |

### parallel: 10 (one process per scheduler)

| Scenario | 1 series | 100 series | 10 000 series |
| --- | --- | --- | --- |
| caliper hoisted handles | **1.33 µs** | **0.50 µs** | **1.25 µs** |
| caliper telemetry (enumerated tags) | 2.29 µs | 2.00 µs | 3.29 µs |
| caliper telemetry (dynamic tags) | 2.96 µs | 2.25 µs | 4.13 µs |
| peep (Storage.ETS) | 32.17 µs | 2.96 µs | 3.96 µs |
| peep (Storage.Striped) | 1.79 µs | 1.92 µs | 3.67 µs |
| telemetry_metrics_prometheus_core | 83.08 µs | 65.88 µs | 71.46 µs |

The single-series column under full contention is the interesting one: ten
processes hammering *one* label set. Caliper's slab and Peep's striped tables
both hold up (1.33 µs / 1.79 µs); Peep's single ETS table collapses to 32 µs on
the shared bucket lock, and TMPC — which routes distribution writes into a
shared `duplicate_bag` and counters through `:ets.update_counter` on one row —
collapses to 83 µs, a 45× regression from its own single-writer number.

### Allocation per iteration

Identical at every cardinality and parallelism, so one table covers all of them.
Subtract the 0.47 KB baseline:

| Scenario | allocated | net of baseline |
| --- | --- | --- |
| baseline | 0.47 KB | — |
| caliper hoisted handles | 0.53 KB | **0.06 KB** |
| caliper telemetry (enumerated tags, dense) | 0.75 KB | 0.28 KB |
| caliper telemetry (sparse, either flavour) | 1.10 KB | 0.63 KB |
| telemetry_metrics_prometheus_core | 2.19 KB | 1.72 KB |
| peep (either storage) | 2.96 KB | 2.49 KB |

The handle path allocates 64 bytes for six metric writes — the two boxed floats
the histograms' `log2` produces. Nothing else on that path allocates at all,
which `test/overhead_test.exs` asserts structurally (zero minor GCs over a
million writes).

### Storage selection, and what it costs

| Input | tag domains | storage chosen | reporter boot |
| --- | --- | --- | --- |
| 1 series | 1 × 1 × 1 | dense | 2.0 ms |
| 100 series | 2 × 2 × 25 | dense | 3.8 ms |
| 10 000 series | 5 × 5 × 400 | sparse — product 14 436 > 4096 | 1.0 ms |

Declaring `values:` is a request, not a command: `Caliper.Metric.dense_size/2`
refuses to materialize a cartesian product above
`Caliper.Metric.max_dense_size/0` (4096 cells, counting each tag's `__other__`
slot) and the metric takes the sparse path instead. That is why the 10 000-series
column shows the enumerated and dynamic rows within noise of each other — they
are running the same code. The dense win is real but bounded: 0.92 µs vs
1.21 µs at one series, 1.46 µs vs 1.29 µs at 100.

Resolving handles is a cold-path cost worth knowing: 60 000 handles over 10 000
label sets took 445 ms, because each of the 20 000 histogram series allocates
its own `:atomics` array through the registrar.

## Results: export (`bench/scrape.exs`)

One fresh sample per series is recorded before every iteration (in an unmeasured
`before_each` hook), so each scrape reflects a live event stream rather than a
frozen table — which is the only fair way to measure TMPC, whose distribution
aggregation happens at scrape time.

| Series | caliper | peep | TMPC |
| --- | --- | --- | --- |
| 100 | **5.07 ms** | 16.83 ms | 13.18 ms |
| 1 000 | **66.4 ms** | 252 ms | 134 ms |
| 10 000 | 1.95 s | 3.05 s | **1.80 s** |

Allocation per scrape: 6.3 / 65 / 651 MB for caliper, 12.7 / 127 / 1309 MB for
peep, 6.3 / 65 / 658 MB for TMPC.

Output size, same populations:

| Series | caliper | peep | TMPC |
| --- | --- | --- | --- |
| 100 | 569 KB / 5 015 lines | 2 418 KB / 22 013 lines | **335 KB / 3 412 lines** |
| 1 000 | 5.7 MB / 50 015 | 24.4 MB / 220 013 | **3.4 MB / 34 012** |
| 10 000 | 58 MB / 500 015 | 246 MB / 2 200 013 | **34 MB / 340 012** |

Caliper is fastest absolutely up to a few thousand series and fastest per byte
everywhere, but it emits 1.7x TMPC's bytes because its exponential histograms
collapse to a fixed 20-rung `le` ladder where TMPC was configured with 12
explicit boundaries. At 10 000 series that extra exposition is what brings it
level with TMPC rather than ahead. Peep emits 105 `le` rungs per distribution
series and pays for it on both axes.

The fixed ladder is deliberate — a ladder that changed with which buckets
happened to be non-empty would mint and retire series on every scrape and make
`histogram_quantile` interpolate across moving boundaries — and its width is a
knob: `prom_buckets:` sets the rung count, `range:` and `scale:` set the window
and the resolution, and `buckets:` replaces it with explicit boundaries
outright. Anyone exporting tens of thousands of distribution series through the
*text* format should use one of them. The OTLP sink has no such cost: it ships
the dense array as-is.

## Results: distribution storage (`bench/histogram.exs`)

No telemetry, no registry, no tags: just the bucket write.

| | median | net of baseline | allocated |
| --- | --- | --- | --- |
| baseline (pick a value) | 42 ns | — | 480 B |
| peep atomics, `max_value: 10_000` (47 buckets) | 125 ns | 83 ns | +32 B |
| peep atomics, default (105 buckets) | 125 ns | 83 ns | +32 B |
| caliper exponential, integer (308 buckets) | 125 ns | 83 ns | +32 B |
| caliper exponential, float (308 buckets) | 166 ns | 124 ns | +48 B |
| caliper explicit, 12 boundaries | 166 ns | 124 ns | **+0 B** |

Within noise of Peep at the median, for an array that records four more things:
`count`, `sum`, `min` and `max` are maintained per observation (min/max via a
bounded CAS loop) so the OTLP data point is complete without a second pass.
Peep's `insert/2` writes a bucket and a sum, and rounds that sum to an integer.

The explicit scheme allocates nothing at all — a binary search over a bounds
tuple touches no floats — while the exponential scheme boxes the one float
`log2` returns. The exponential array is 308 buckets (2.5 KB) for a
millisecond-unit metric against Peep's 105, because its window is derived from
the metric's unit (100 µs … 1 min for milliseconds) rather than from a single
global `max_value`; `range:` and `scale:` narrow it further.
