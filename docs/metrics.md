# Metrics: kinds, units, tags, cardinality

## The four kinds

Four kinds, each with its own storage strategy. The kind you declare decides
how it is stored, how it is exported, and what it costs to record.

| Kind | Meaning | Storage | Prometheus | OTLP |
|---|---|---|---|---|
| `counter` | "how many times" | `:counters` slab | `counter`, `_total` suffix | `Sum`, monotonic |
| `sum` | "how much, in total" | `:counters` slab | `counter`, or `gauge` when `monotonic: false` | `Sum` |
| `gauge` | "what is it right now" | `:atomics` slab | `gauge` | `Gauge` |
| `histogram` | "what is the distribution" | one `:atomics` array per series | `histogram` | `ExponentialHistogram` |

### `counter`

```elixir
counter :requests, doc: "Requests served"
```

Records `+1` per event. The handler never reads the measurements map at all —
it short-circuits — so a counter is the cheapest thing you can declare.

Use it for "how often did X happen". If you want "how long did X take", that is
a `histogram`.

### `sum`

```elixir
sum :response_bytes, measure: :resp_bytes, unit: :byte, doc: "Bytes written"
```

Adds a measurement. Monotonic by default, so it exports as a Prometheus
`counter` and you query it with `rate()`. For something that can go down —
a running balance, a queue delta — set `monotonic: false` and it exports as a
gauge.

Floats are exact: declaring a non-integer unit sets `sum_scale` so the value is
accumulated as fixed point and divided back at export. (`peep` rounds every
histogram sample to an integer, which turns a distribution of sub-millisecond
latencies into a sum of zero.)

### `gauge`

```elixir
gauge :pool_size, measure: {MyApp.Repo, :pool_size, []}, doc: "Connections"
```

Last value wins. Almost always declared inside a `poll` block, because a gauge
is a *sample of state* rather than a record of an event.

A gauge that has never been set is **absent** from the exposition, not `0`.
`0` is a legitimate gauge value, so the slab is initialised to a sentinel and
the distinction is preserved — a dashboard panel that reads "no data" is
telling you the truth.

### `histogram`

```elixir
histogram :duration,
  measure: :duration,
  unit: {:native, :millisecond},
  doc: "Request duration"
```

The default is an OpenTelemetry base-2 exponential histogram: no boundaries to
guess, bounded relative error, and a lossless mapping to OTLP. Per series it
keeps `count`, `sum`, `min`, `max`, zero/negative counts, under/overflow, and a
dense bucket array — about 2.5 KB for a millisecond-unit metric.

What that buys you over classic buckets: you do not have to know the latency
range in advance. Prometheus' `DefBuckets` is fixed at 5 ms … 10 s regardless
of what you are measuring, and a metric whose real distribution sits outside
the configured range produces quantiles that are pure fiction.

Tune with `scale:` (resolution) and `range:` (window):

```elixir
histogram :duration,
  measure: :duration,
  unit: {:native, :millisecond},
  scale: 5,                  # ~1.1% relative error; 4 (default) is ~2.2%
  range: {0.1, 60_000},      # in export units
  doc: "..."
```

Declare explicit boundaries only when you need an **exact** ratio at a specific
threshold — an SLO burn rate over `le="0.3"` is exact where any sketch is an
estimate:

```elixir
histogram :duration,
  measure: :duration,
  unit: {:native, :second},
  buckets: [0.1, 0.3, 1.0, 3.0],
  doc: "..."
```

There is no `summary`. It is the legacy OTLP type, it cannot be merged across
instances, and a histogram with a declared `scale:` answers the same question
better. Sinks declare their capabilities, so an unsupported kind is a boot-time
error rather than a metric that silently never appears.

## Units

```elixir
unit: :byte
unit: :second
unit: {:native, :millisecond}   # measurement is :erlang.monotonic_time native
unit: {:microsecond, :second}   # measurement is in microseconds, report seconds
unit: {0.001, :second}          # arbitrary factor
```

Known units: `:unit`, `:count`, `:byte`, `:kilobyte`, `:megabyte`, `:second`,
`:millisecond`, `:microsecond`, `:nanosecond`, `:percent`, `:ratio`, `:hertz`,
`:celsius`, `:joule`, `:watt`, `:volt`, `:ampere`.

The unit drives four things, all resolved once at registration:

* the exported name suffix (`_milliseconds`);
* the OTLP UCUM unit (`ms`);
* the default histogram window (100 µs … 1 min for milliseconds);
* the Grafana panel unit on the generated dashboard.

**Conversion happens at export, never at ingest.** `Telemetry.Metrics`
implements `unit:` by wrapping the measurement in a closure that multiplies by
a float — one anonymous call and one boxed float per event, per metric.
Caliper stores the raw measurement and keeps the factor on the definition, so
the observe path stays integer-only and allocation-light. A 300 µs request
observed in milliseconds contributes exactly `0.3` to the sum.

### Milliseconds, and what `promtool` thinks of them

Every bundled integration defaults to `duration_unit: :millisecond`, so
durations export as `_milliseconds`. Running the exposition through
`promtool check metrics` reports:

```
my_app_http_duration_milliseconds use base unit "seconds" instead of "milliseconds"
```

That is a lint, not a parse error, and it is a deliberate disagreement.
Prometheus convention is base units; BEAM durations arrive in native units
that are milliseconds-shaped in practice, and every Elixir dashboard in
circulation reads milliseconds. Exporting seconds by default would make the
numbers unfamiliar to the people reading them.

If you want a `promtool`-clean exposition, every integration takes the
option, and the histogram window follows the unit automatically:

```elixir
integration Caliper.Integrations.Phoenix, duration_unit: :second
```

Do it consistently or not at all — mixing units across integrations makes a
dashboard that silently compares seconds against milliseconds.

## Tags

A metric's tags are a **closed, ordered** set declared up front. At runtime
they are a tuple of the raw terms the event carried — atoms stay atoms,
integers stay integers — rendered to text exactly once, when the series is
first seen.

```elixir
event [:my_app, :http, :stop] do
  tag :method, values: ~w(GET POST PUT DELETE)   # enumerated domain
  tag :status, from: [:conn, :status]            # nested metadata path
  tag :source, default: "none"                   # miss value
  tag :route,  fun: &__MODULE__.route/1          # escape hatch

  counter :requests, doc: "..."
end
```

Tags declared in an `event` block apply to **every** metric in it. That is not
only tidier — metrics sharing a tag spec also share one extractor at runtime,
so six metrics on one event compute their tags once.

Per-metric tags are additive:

```elixir
counter :exceptions, tags: [kind: [:error, :exit, :throw]], doc: "..."
```

### `values:` is the load-bearing option

```elixir
counter :requests, tags: [method: ~w(GET POST), status_class: ~w(2xx 4xx 5xx)]
```

When **every** tag of a metric declares its domain, the whole series space is
materialized at boot in one slab and the series index becomes arithmetic:
recording is a single `:counters.add/3` with no hashing, no ETS, no allocation.
It also means:

* cardinality is bounded by construction;
* a value outside the domain folds into `__other__` instead of minting a
  series;
* every declared combination appears in the exposition from boot, at `0`, so a
  dashboard panel is never empty just because nothing has happened yet;
* the Grafana generator turns the domain into a `custom` template variable.

Above `Caliper.Metric.max_dense_size/0` (4096 cells) the trade flips and the
metric falls back to sparse storage automatically — materializing a large
cartesian product costs boot time and catalog rows for series nobody touches.

## Cardinality

Three layers, in the order you should reach for them.

**1. Declare the domain.** `values:` prevents the leak rather than cleaning up
after it.

**2. Cap the metric.** `max_series:` (default 10 000) is enforced at series
creation:

```elixir
counter :requests, tags: [:route], max_series: 2_000, doc: "..."
```

Past the cap, further label combinations are **merged** into a single
`__other__` series rather than dropped — OpenTelemetry's cardinality-limit
semantics — so the metric's total stays correct even once the breakdown is
lost. A warning names the metric and the cap.

**3. Look at it.**

```elixir
iex> Caliper.series_counts(MyApp.Metrics)
%{"my_app_http_requests_total" => 1947, "my_app_signups_total" => 3}
```

Things that look like tags and are not: user ids, request ids, full URLs,
error messages, raw SQL. If a value is unbounded it belongs in a log or a
trace, not a label.

## Routing a metric to specific sinks

```elixir
histogram :detailed_latency, measure: :duration, sinks: [:otlp], doc: "..."
```

The metric is recorded once into shared storage and read only by the sinks
listed. Useful for high-resolution metrics you want in OTLP but not in a text
scrape.
