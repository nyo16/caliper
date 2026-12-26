# Design

`Telemetry.Metrics` is the shared vocabulary of Elixir metrics, and almost
every backend — including prom_ex, via
`telemetry_metrics_prometheus_core` — builds on it. It is a good abstraction,
and it is why instrumentation is portable across backends at all.

Caliper does not use it. Three of its choices are hard to undo later, and all
three are the kind of thing you can only change at the bottom of the stack:

1. **Metric identity is a side effect of a string.** `Telemetry.Metrics` parses
   `"phoenix.endpoint.stop.duration"` into an event name and a measurement key.
   Tags are produced by an arbitrary `tag_values` function evaluated per metric
   per event. Nothing about a metric is known to the compiler.
2. **The hot path allocates.** A unit conversion wraps the measurement in a
   closure and boxes a float; a `tag_values` function builds a map; that map
   goes inside an ETS key, so it is hashed on every write and copied on first
   insert.
3. **Storage is coupled to one wire format.** The Prometheus-oriented backends
   emit Prometheus text; the OTLP bridges each bring their own storage. Running
   both means instrumenting twice and paying for two copies.

Caliper fixes identity at declaration time, keeps the observe path integer-only
and allocation-light, and separates storage from sinks entirely.

---

## Pipeline

```
 declaration (DSL, compile time)
        │
        ▼
 plan (one :persistent_term entry, boot time)
        │
        ├── telemetry handler — one per event name, :telemetry.persist()
        ├── poller          — writes straight into storage, no event round trip
        └── handle          — hoisted, resolves to a NIF call
                 │
                 ▼
          storage: :counters / :atomics slabs + an ETS series index
                 │
                 ▼
          snapshot (one read model)
                 │
        ┌────────┼─────────┬──────────────┐
        ▼        ▼         ▼              ▼
   Prometheus   OTLP     StatsD      your sink
```

Writes happen once. Sinks read. Adding the OTLP sink next to the Prometheus one
costs one periodic read, not a second copy of every series and not a second
write per observation.

---

## The observe path

### Three resolutions, one storage

| Path | Cost per observation | When |
|---|---|---|
| **Dense** | one `:counters.add/3`, index computed arithmetically | every tag declares `values:` |
| **Hoisted handle** | one `:counters.add/3` / `:atomics` sequence | caller keeps the handle |
| **Sparse** | one `:ets.lookup_element/4` + the above | dynamic tag values |

The dense path is the differentiator. When a metric declares

```elixir
counter :requests, tags: [method: ~w(GET POST), status_class: ~w(2xx 4xx 5xx)]
```

the entire series space is known at boot, so it is materialized as a single
`:counters` array and the series index is a mixed-radix fold over the tag tuple.
There is no hash, no ETS, no allocation, and the cardinality is bounded by
construction. Values outside a declared domain fold into a trailing `__other__`
slot — Go's `ConstrainableLabels`, made declarative.

No other BEAM metrics library does this. `peep` and
`telemetry_metrics_prometheus_core` both go through an ETS key containing a map
on every single write.

### Why `:counters` for scalars

`:counters.new(n, [:write_concurrency])` keeps one cell per scheduler per index.
Writers never share a cache line and never take a lock; `get/2` sums the cells
at read time, which is paid once per scrape rather than once per event.

`:ets.update_counter` on a shared `set` contends on a bucket lock even with
`write_concurrency: :auto`. On a single hot series the published gap is roughly
0.2M ops/s for shared ETS against tens of millions for per-scheduler storage.

`peep` works around this by striping the ETS key with `scheduler_id`, which
multiplies the row count by the number of schedulers and makes every scrape
`O(series × schedulers)`. Caliper gets the same write scaling from `:counters`'
internal striping without inflating the read.

### Why nothing is converted on the way in

`Telemetry.Metrics` implements `unit: {:native, :millisecond}` by replacing the
measurement key with a closure that multiplies by a float ratio. Per event, per
metric: one anonymous function call and one boxed float. Reporters that need
integers then round it back — `peep` does `round(value)` on every histogram
sample, so a distribution of sub-millisecond values has a `_sum` of zero.

Caliper stores the raw measurement and keeps the conversion factor on the metric
definition. The factor is applied once, at export, to an aggregate. A
`300 µs` request observed in milliseconds contributes `0.3` to the sum, exactly,
and the hot path never sees a float.

### Tags are tuples of raw terms

A tag set is positional and closed, so a map buys nothing. `{200, "GET"}` costs
three words and hashes in constant time. Values stay as whatever the event
carried — atoms stay atoms, integers stay integers — and are rendered to text
exactly once, when the series is created.

The `Telemetry.Metrics` shape puts this work in a `tag_values` closure instead,
so it recurs per metric per event: prom_ex's Phoenix plugin runs
`Atom.to_string/1` plus `String.trim_leading/2` on module names, and
`String.to_existing_atom/1` on an interpolated string, each time. That is the
cost of describing tags as a function rather than as data.

---

## Distributions

Storage is **one fixed `:atomics` array per series**, laid out as

```
1 count   2 sum   3 min   4 max
5 zero    6 neg   7 underflow   8 overflow
9.. dense buckets
```

and the default bucketing is the OpenTelemetry base-2 exponential scheme:
`base = 2 ** (2 ** -scale)`, bucket `i` covering `(base**i, base**(i+1)]`, so

```elixir
index = ceil(:math.log2(value) * (1 <<< scale) + bias) - 1
```

One BIF, one multiply, one `ceil`.

**`bias` is the trick that makes this free.** OTLP transmits only `scale` and
`offset`, so bucket indices have to describe the *exported* value while the
stored value is raw. Because `log2(v * k) = log2(v) + log2(k)`, folding
`log2(export_scale) * 2**scale` into the index as a constant makes the index
exact in export units at zero runtime cost. Without it, either every sample
would have to be converted (and a float boxed) on the way in, or the histogram
would have to be re-based at export.

### Why dense, and why no rescaling

Go's native histograms store buckets in a `sync.Map`, which forces ~200 lines of
hot-path machinery (`limitBuckets`, `doubleBucketWidth`, `maybeWidenZeroBucket`,
plus a hot/cold buffer swap and a spin-wait) to stop the bucket count exploding.
Bounding the *index range* instead makes all of it dead code: out-of-range
values land in the underflow and overflow slots, and the array is allocated once
per series. At the default scale 4 (~2.2% relative error) a millisecond-range
histogram is around 350 slots, under 3 KB per series.

The Go design also cannot be ported faithfully: its reader spins on
`waitForCooldown` until in-flight writers drain, which is safe for a goroutine
that will be scheduled within microseconds and unsafe for a BEAM process that
can be preempted between two `:atomics` calls — or killed between them, in which
case the reader spins forever.

Caliper stores cumulative values and never resets. Readers derive `count` from
the slots they actually summed, so `count == Σbuckets` holds by construction and
a torn read can never surface as a non-monotonic histogram, which is the only
tearing symptom Prometheus rejects. Sinks that need deltas subtract their own
previous export — which is what every OpenTelemetry SDK does internally anyway.

### Three wire formats from one array

| Target | Conversion |
|---|---|
| OTLP `ExponentialHistogram` | trim leading/trailing zeros — the dense array *is* the wire shape |
| OTLP `Histogram` (`histograms: :explicit`) | prefix-sum onto the fixed `le` ladder |
| Prometheus text | the same prefix-sum, same `le` values |

The `le` ladder is **fixed at registration**, not derived from which buckets
happen to be non-empty. If the exported `le` set moved with the data, every
scrape would mint and retire series and `histogram_quantile` would interpolate
across a shifting ladder.

Explicit `le` boundaries remain available per metric, because an SLO ratio over
`le="0.3"` is exact where any sketch is an estimate.

---

## Export

Everything derivable is derived once, at registration:

* the sanitized Prometheus name, with the unit word and `_total` suffixes
  applied per the OTel/Prometheus compatibility rules;
* the `# HELP` / `# TYPE` block;
* the full `{label="value",...}` fragment per series, **flattened to a binary**,
  so ETS shares it on read instead of copying it;
* the OTLP `KeyValue` attribute block, **pre-encoded to protobuf bytes**, for the
  same reason — attribute blocks dominate an OTLP payload and a series'
  attributes never change.

A scrape then reads integers and assembles iodata. It never copies an ETS table
(`peep` calls `:ets.tab2list/1` once per scheduler per scrape), never aggregates
raw samples (`telemetry_metrics_prometheus_core` keeps one `duplicate_bag` row
*per observation* and sorts them all at scrape time), and never runs a regex.

### OTLP without a dependency

`opentelemetry_exporter` pulls eight transitive packages — an entire HTTP/2
server stack — to make one unary gRPC call that is not needed, since every
collector accepts OTLP over HTTP on 4318. `:protobuf`'s reflective encoder needs
the whole message graph materialized as structs first.

Caliper's encoder is ~300 lines of iodata construction against frozen field
numbers, with zero runtime dependencies, and it can emit straight from storage
with cached attribute binaries — which generated code structurally cannot.

It is verified two ways: an independent protobuf reader in the test suite that
knows nothing about the encoder, and an end-to-end push into a real
OpenTelemetry Collector and Prometheus.

---

## Cardinality

Neither prom_ex nor the `Telemetry.Metrics` shape it builds on has a place to
put a cardinality limit: tag values come from arbitrary functions, so there is
nothing to validate them against. peep added `prune_tags/2` to clean up after
the fact.

Caliper has three layers:

1. **Declared domains** (`values:`) prevent the leak rather than cleaning up
   after it, and enable the dense path.
2. **`max_series:` per metric** with OpenTelemetry's overflow semantics: beyond
   the cap, further label combinations are *merged* into a `__other__` series,
   so the metric's total and sum stay correct even once the breakdown is lost.
3. **`Caliper.series_counts/1`** reports live series per metric for debugging.

---

## What is deliberately not here

* **No GenServer on the observe path.** `Caliper.Registrar` is called once per
  *new series*, never per observation, which is what makes it safe to serialize
  slot allocation and cardinality enforcement through one process.
* **No runtime module compilation.** `peep` 4.0 compiled a module at runtime to
  get its config into the literal pool; `:telemetry.persist/0` (telemetry 1.4)
  makes that unnecessary, and Caliper requires it.
* **No `:ets.info(tab, :size)` anywhere near a scrape.** With
  `decentralized_counters: true` that call is documented as very slow; `peep`
  exposes it as a periodic metric.
* **No `@on_load` declaration hook.** `prometheus.ex` had the right idea with
  compile-time declarations and the wrong mechanism; declarations here produce a
  `__caliper_metrics__/1` manifest that a supervisor reads at boot.
