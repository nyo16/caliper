# Caliper

[![CI](https://github.com/nyo16/caliper/actions/workflows/ci.yml/badge.svg)](https://github.com/nyo16/caliper/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/caliper.svg)](https://hex.pm/packages/caliper)
[![Docs](https://img.shields.io/badge/docs-hexdocs-purple.svg)](https://hexdocs.pm/caliper)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/nyo16/caliper/blob/master/LICENSE)

Fast, declarative telemetry metrics for the BEAM. One storage, many sinks:
Prometheus, OpenTelemetry (OTLP), StatsD, Kafka, Google Cloud Pub/Sub,
ClickHouse.

Elixir already has good answers here.
[`prom_ex`](https://github.com/akoutmos/prom_ex) made per-library
instrumentation and curated Grafana dashboards a normal thing to expect, and
[`peep`](https://github.com/rkallos/peep) showed how far lock-free BEAM
primitives can take a metrics backend. Caliper is a third point in that design
space, built around two bets: that instrumentation should be *declared* rather
than assembled, and that the declaration should be rich enough to drive
storage layout, cardinality limits, dashboards and docs from one source.

> **The name.** A caliper is the instrument you reach for when a ruler is not
> precise enough: it measures without deforming what it measures, and it reads
> the same value every time. Both properties are the design goal here — a hot
> path that does not perturb the system it observes, and a histogram that does
> not quietly round your sub-millisecond latencies to zero. It is also, quite
> literally, a gauge.

## Installation

```elixir
def deps do
  [{:caliper, "~> 0.7.0"}]
end
```

The only runtime dependency is `:telemetry`. Everything each integration
touches — Phoenix, Ecto, Oban, Req and the rest — is optional and used only
when it is already in your tree.

## Usage

```elixir
defmodule MyApp.Metrics do
  use Caliper, otp_app: :my_app

  integration Caliper.Integrations.Beam
  integration Caliper.Integrations.Phoenix
  integration Caliper.Integrations.Ecto, repos: [MyApp.Repo]
  integration Caliper.Integrations.Logger

  sink Caliper.Sink.Prometheus, port: 9568
  sink Caliper.Sink.OTLP, endpoint: "http://otel-collector:4318"
  sink Caliper.Sink.Kafka, endpoints: [{"kafka", 9092}], topic: "otlp_metrics"

  counter :signups,
    doc: "Completed signups",
    tags: [plan: ~w(free pro enterprise)]
end
```

```elixir
children = [MyApp.Metrics, MyApp.Repo, MyAppWeb.Endpoint]
```

That is the whole setup. `/metrics` is served on 9568, OTLP is pushed to the
collector, and both read the same storage. `otp_app` becomes the exported name
prefix, so that counter scrapes as `my_app_signups_total`.

**Documentation: [docs/](docs/README.md)** — [getting started](docs/getting-started.md) ·
[metrics](docs/metrics.md) · [DSL](docs/dsl.md) ·
[integrations](docs/integrations/README.md) · [sinks](docs/sinks.md) ·
[dashboards](docs/dashboards.md) · [operations](docs/operations.md) ·
[design](docs/design.md)

## Design comparison

Where the three libraries sit, mechanically. Every row is a deliberate
trade-off, not a scoreboard: prom_ex optimizes for breadth of ready-made
dashboards, peep for a small and predictable core, Caliper for pushing work to
compile time.

| | prom_ex | peep | Caliper |
|---|---|---|---|
| Declaration | `Telemetry.Metrics` structs in a behaviour | none (reuses the structs) | a DSL that compiles to a plan |
| Tag extraction | an anonymous closure per metric per event | shared closure per event | a compiled tuple builder, shared per event |
| Unit conversion | a closure + a boxed float per event | same, then `round/1` | once, at export |
| Scalar storage | ETS `set`, map inside the key | ETS striped by scheduler, map inside the key | `:counters` slab; arithmetic index when tags are enumerated |
| Distributions | one `duplicate_bag` row per observation, aggregated at scrape | fixed buckets in `:atomics`, integer-rounded sum | base-2 exponential in `:atomics`, exact sum, min/max |
| Scrape | sorts the raw samples, two `GenServer.call`s | `tab2list` per scheduler, re-renders every label | walks a catalog, reads integers, pre-rendered labels |
| Cardinality control | left to the caller | `prune_tags/2` | declared domains, `max_series` + overflow series |
| Sinks | Prometheus text | Prometheus text, StatsD | Prometheus text, OTLP, StatsD, Kafka, Pub/Sub, ClickHouse — one storage |
| Integrations | 10 | — | 29 |
| Dashboards | curated per plugin, hand-tuned JSON | — | generated from the declarations |
| Docs | hand-written | — | generated from the declarations |

The prom_ex column describes it together with
`telemetry_metrics_prometheus_core`, the backend it delegates storage and
exposition to; most of the mechanics in those rows belong to that library
rather than to prom_ex itself.

Hand-tuned dashboards are a real advantage of prom_ex's approach, not only a
maintenance cost: a human can lay out a panel that no generator would infer.
Caliper trades that for dashboards that cannot go stale.

Details and measurements: [docs/design.md](docs/design.md).

## Measured

Six metrics recorded per event, same payload, same machine (M1 Max, OTP 29).
Full tables, method and caveats in [bench/README.md](bench/README.md).

### Recording

Medians, both columns from the same run so they can be compared.

| Scenario | 1 series | 10 writers, 1 hot series |
|---|---|---|
| Caliper, hoisted handle | **0.33 µs** | **1.38 µs** |
| Caliper, telemetry + enumerated tags | 1.04 µs | 2.46 µs |
| Caliper, telemetry + dynamic tags | 1.21 µs | 3.17 µs |
| peep (Striped) | 1.58 µs | 1.92 µs |
| peep (ETS) | 1.54 µs | 46.5 µs |
| telemetry_metrics_prometheus_core | 1.83 µs | 59.9 µs |

Allocation per iteration, net of baseline:

| handle | dense | sparse | TMPC | peep |
|---|---|---|---|---|
| **0.06 KB** | 0.30 KB | 0.66 KB | 1.72 KB | 1.98 KB |

The right-hand column is the interesting one, and it is a story about
contention rather than about any library being careless. A single shared ETS
table is a perfectly reasonable design until many schedulers write the same
key: TMPC goes from 1.83 µs to 59.9 µs under ten writers on one hot series,
and peep's ETS storage from 1.54 µs to 46.5 µs, because every observation
takes the same bucket lock. The comparable Caliper path (telemetry,
enumerated tags) goes 1.04 µs → 2.46 µs, because
`:counters.new(n, [:write_concurrency])` gives each scheduler its own cell and
sums them only at export.

peep reached the same conclusion first, and its **Striped** storage is the
best of all of them under contention — 1.92 µs, ahead of Caliper's 2.46 µs.
Against peep the difference is not contention: it is allocation per event, and
distribution fidelity, since peep rounds histogram sums to integers.

Single-writer, the three are within roughly 2x of each other, which is the
regime most applications actually run in. The telemetry-driven paths include
one `:persistent_term` read per event — about 42 ns, measured directly — to
look up the metric plan; the hoisted-handle path skips it.

### Export

| Series | Caliper | peep | TMPC |
|---|---|---|---|
| 100 | **5.07 ms** | 16.8 ms | 13.2 ms |
| 1 000 | **66.4 ms** | 252 ms | 134 ms |
| 10 000 | 1.95 s | 3.05 s | **1.80 s** |

Caliper is fastest per byte everywhere, and fastest absolutely up to a few
thousand series. At 10 000 it falls 1.08x behind TMPC in the **text** format,
because its exponential histograms collapse to a fixed 20-rung `le` ladder
where TMPC was configured with 12 explicit boundaries — more rungs, more bytes
to render. `prom_buckets:`, `range:` or explicit `buckets:` close that gap, and
the OTLP sink has no such cost: it ships the dense array as-is.

### Why

* **No ETS on the write path.** Enumerated tag domains (`values:`) become a
  mixed-radix index into one `:counters` slab, so recording is an arithmetic
  index plus one `:counters.add/3`. No lookup, no term copy, no lock.
* **Distributions in `:atomics`.** One preallocated array per series, indexed
  by the IEEE exponent of the value, so a distribution costs the same as a
  counter. Keeping raw samples and aggregating at scrape time — the
  `telemetry_metrics_prometheus_core` approach — gives exact quantiles at any
  boundary, at the cost of a scrape that scales with traffic rather than with
  series count. Pre-bucketing is the opposite trade.
* **Nothing boxed per event.** Unit conversion, label rendering and bucket
  bounds are resolved at compile or registration time, not per observation —
  including the export-scale bias folded into the histogram index, so storage
  stays integer and export stays exact.
* **Tags extracted once.** A block's tags are declared once and shared by every
  metric in it. Because `Telemetry.Metrics` describes a metric in isolation,
  each one carries its own `tag_values` closure and three HTTP metrics resolve
  the same route three times. Sharing the extractor is the main reason the
  declarative form is also the faster one — it is a consequence of the
  grouping, not of anyone writing slow code.

### Correctness under failure

Speed that loses data is not a feature. Push sinks advance their delta
checkpoint **only on a successful send**, so a collector outage costs a
`:cumulative` sink resolution and a `:delta` sink nothing at all — the windows
merge. Memory does not grow with outage length: the checkpoint is one entry per
series whether the destination is up or down.
[docs/sinks.md](docs/sinks.md) has the full table, and why there is
deliberately no disk spool.

## Recording

Three shapes, increasing in speed:

```elixir
# By name.
Caliper.inc(MyApp.Metrics, :signups, plan: "pro")

# Generated accessor — a typo is a compile error.
MyApp.Metrics.signups(plan: "pro") |> Caliper.inc()

# Hoisted handle — resolve once, keep it, then every record is one NIF call.
handle = MyApp.Metrics.signups(plan: "pro")
Caliper.inc(handle)
```

Most metrics use none of these: they are declared against a `:telemetry` event
in an integration and recorded by the handler.

## Integrations

Twenty-nine, each with a generated reference page in
[docs/integrations/](docs/integrations/README.md).

| | |
|---|---|
| **Web** | `Phoenix`, `Plug`, `Bandit`, `Cowboy`, `PhoenixLiveView`, `Absinthe` |
| **Data** | `Ecto`, `DBConnection`, `Redix`, `Cachex`, `Nebulex` |
| **Clients** | `Req`, `Finch`, `Tesla`, `Swoosh` |
| **Jobs** | `Oban`, `Broadway`, `Quantum` |
| **Messaging** | `Brod`, `PubsubGrpc`, `GRPC` |
| **AI** | `ReqLLM`, `LangChain`, `Nous` |
| **Platform** | `Beam`, `Logger`, `Distribution`, `Allocators`, `System` |

### LLM metrics

The three AI integrations export the signals an LLM bill and an LLM SLO are
made of: latency, time-to-first-token, prompt and completion tokens, cache
reads and writes, and cost where the library computes it — segmented by
provider and model.

Two things make them harder than they look, and both are handled:

* **Tokens live in metadata, not measurements.** Every one of the three puts
  counts in the metadata map, so each token metric reads metadata through a
  `measure:` function. A provider that reports no usage records *nothing*
  rather than zero, because a zero would claim the call was free.
* **A failed LLM call usually does not raise.** LangChain returns
  `{:error, %LangChainError{}}` and fires `:stop`, not `:exception`. The
  `result` tag on `langchain_llm_calls_total` is the error rate; an
  exception-only metric would report a perfect success rate through an outage.

Per-chunk events are never attached. `req_llm`'s
`[:req_llm, :reasoning, :update]` fires on every change of the reasoning-token
count during a stream, and LangChain's `:on_llm_new_delta` fires per chunk —
both are thousands of events per response, and both are skipped in favour of
the once-per-call events that carry the same conclusion.

Nous emits 77 telemetry events across 65 names; the integration attaches to
**eleven**. `[:nous, :provider, :request, *]` duplicates
`[:nous, :agent, :model, *]` for the same HTTP call with less information, so
attaching both would double-count every token.

The platform set covers signals no other BEAM metrics library exports today:

* **`Logger`** — log volume by level, from a `:logger` handler that does one
  `:counters.add/3` per event. `rate(log_events_total{level="error"}[5m])` turns
  every `Logger.error/1` anyone ever wrote into an alert.
* **`Distribution`** — per-peer distribution channel queue depth, the signal
  that precedes a `busy_dist_port` stall, plus per-peer traffic and node churn.
* **`Allocators`** — carrier utilization per allocator: the "RSS is 8 GB but
  `:erlang.memory/0` says 2 GB" diagnosis, which otherwise needs `recon`
  attached to a production node by hand.
* **`DBConnection`** — pool saturation across Postgrex, MyXQL, Tds and Exqlite.
  Ecto tells you how long a query took; this tells you how close the pool is to
  exhaustion right now.
* **`Beam`** — including scheduler utilization split by normal / dirty_cpu /
  dirty_io, which is the only correct source of BEAM CPU usage.

`Req` is a gap of the same kind, and an understandable one: Req delegates transport to
Finch and points users at `Finch.Telemetry`, which is the right place for
*wire* metrics. It is one layer too low for call metrics, though — retries and
redirects happen above it, so a call that retries three times appears as four
unrelated fast requests, and HTTP/2 reports no status at all.
`Caliper.Req.attach/2` adds the call-level span, and the two integrations
together make the retry rate a single query:

```promql
rate(my_app_finch_requests_total[5m]) / rate(my_app_req_requests_total[5m])
```

The `route` label comes free from Req's own `path_params` template, so
`/users/:id` is one series rather than one per user id.

## Writing an integration

```elixir
defmodule MyApp.Metrics.Cache do
  use Caliper.Integration, name: :cache, prefix: [:cache]

  option :name, required: true

  event [:my_app, :cache, :lookup] do
    tag :result, values: ~w(hit miss)
    tag :store, from: [:cache, :name]

    counter :lookups, doc: "Cache lookups"
    histogram :latency, measure: :duration, unit: {:native, :microsecond}, doc: "Lookup latency"
  end

  poll every: :timer.seconds(10) do
    gauge :entries, measure: {__MODULE__, :size, []}, doc: "Entries held"
  end
end
```

Tags are declared once per event and shared by every metric in it — both the
clearer shape and the faster one. `from:` compiles to a nested map match, with
no closure. `values:` declares the domain, which puts the metric in a dense
slab and bounds its cardinality.

[docs/writing-integrations.md](docs/writing-integrations.md)

## Dashboards and docs are generated

```sh
mix caliper.dashboard MyApp.Metrics --out priv/dashboards/app.json
mix caliper.docs
```

Panels, queries, units, template variables and heatmaps come from the metric
declarations, because everything needed is already there. So does the
integration reference. `mix caliper.docs --check` fails CI when a page drifts.

Nothing below was drawn by hand. This is `examples/demo` after half an hour,
rendered by the JSON that `mix caliper.dashboard` emitted:

![Generated dashboard: workload rates, quantiles, a duration heatmap and BEAM vitals](docs/assets/dashboard-app.webp)

Every tag becomes a template variable, every histogram gets a rate panel, a
quantile panel and a heatmap, and the unit on the declaration becomes the unit
on the axis — `ops/s`, `MiB`, `ms` — with no panel JSON written by a human.

The LLM integrations are the same generator pointed at a different group, so
provider, model and `finish_reason` are filters rather than hard-coded panels:

![Generated LLM dashboard: request rates and duration quantiles split by provider and model, and time to first chunk](docs/assets/dashboard-llm.webp)

The heatmap is worth a closer look, because it is the storage layout made
visible — the fixed 20-rung base-2 ladder, spanning sub-millisecond to a
minute in one series:

![Request duration heatmap spanning 0.193 ms to one minute](docs/assets/histogram-heatmap.webp)

Nothing re-buckets at scrape time: those rungs are the `:atomics` slots.

## Local stack

```sh
docker compose -f docker/docker-compose.yml up -d
cd examples/demo && mix run --no-halt
```

Kafka and a Pub/Sub emulator are a separate overlay, because both are heavy
and neither is needed for the OTLP path:

```sh
docker compose -f docker/docker-compose.yml \
               -f docker/docker-compose.brokers.yml up -d
cd examples/demo && KAFKA=1 PUBSUB=1 mix run --no-halt
```

ClickHouse is its own overlay, for the same reason — it is a database, and
nothing else in the stack needs it:

```sh
docker compose -f docker/docker-compose.yml \
               -f docker/docker-compose.clickhouse.yml up -d
```

Its schema is applied from `priv/clickhouse/schema.sql`, which
`mix caliper.clickhouse.ddl` generates. The sink never issues DDL itself.

Prometheus on 9090 scraping both the pull sink and the OTLP path, Grafana on
3000 with the generated dashboards provisioned, and an OpenTelemetry Collector
on 4318 forwarding to Prometheus' OTLP receiver — which is the path that
carries Caliper's exponential histograms through as Prometheus **native**
histograms.

## Checks

```sh
mix format --check-formatted   mix credo --strict      mix dialyzer
mix test                       mix test --cover        mix deps.audit
mix caliper.docs --check       mix caliper.dashboard --check
```

CI runs all of these plus three that only fail somewhere else:

* **`mix compile --no-optional-deps`** in `:prod` — compiles all 23
  integrations against the deps a consumer will *not* have. Dev and test pull
  every optional dep in, so a compile-time reference to an optional module is
  invisible here and fatal there. It caught exactly that in `Caliper.Req`.
* **Newest admitted deps**, not `mix.lock` — every optional dep carries an
  open `>=` bound, and an integration reads another library's telemetry
  metadata, which is precisely the contract that moves in a minor release.
* **Live collector and Prometheus**, from the same `docker/docker-compose.yml`
  a laptop uses — the only proof that the hand-rolled OTLP encoder emits bytes
  a real collector accepts, and that exponential histograms arrive as
  Prometheus *native* histograms.

## Status

Requires Elixir 1.19+, OTP 28+, and `:telemetry` 1.4+ (for
`:telemetry.persist/0`). OTP 28 is the floor because the OTLP sink compresses
with `:zstd`, which arrived in that release.

The DSL, the storage layout and the five sinks are settled and covered by
tests. `Caliper.Sink.Transport` is the surface most likely to still move
before `1.0`: it was extracted when the Kafka and Pub/Sub sinks proved the
original single-sink shape incomplete, and a sixth transport may do the same
again. Breaking changes are listed in [CHANGELOG.md](CHANGELOG.md).

Tagging does not publish. The release job additionally requires the
repository variable `HEX_PUBLISH` to be `true`, so a `v*` tag builds and
verifies without pushing anything to Hex.

## Acknowledgements

- [`prom_ex`](https://github.com/akoutmos/prom_ex) by Alex Koutmos, for
  establishing that a metrics library should ship instrumentation *and* the
  dashboards to read it. Several Caliper integrations measure what its plugins
  measure, because those were the right things to measure.
- [`peep`](https://github.com/rkallos/peep) by Richard Kallos, for showing that
  `:atomics` and per-scheduler striping belong under a BEAM metrics backend.
- [`telemetry`](https://github.com/beam-telemetry/telemetry) and
  [`telemetry_metrics`](https://github.com/beam-telemetry/telemetry_metrics),
  which are why a library can be instrumented once and measured by anything.

## License

Apache License 2.0 — see
[LICENSE](https://github.com/nyo16/caliper/blob/master/LICENSE).
