# Operations

## Local stack

```sh
docker compose -f docker/docker-compose.yml up -d
```

| Service | Port | What it is |
|---|---|---|
| Prometheus | 9090 | scrapes the pull sink and the collector; OTLP receiver and native histograms enabled |
| Grafana | 3000 | anonymous admin; `docker/grafana/dashboards/` provisioned into a `Caliper` folder |
| OpenTelemetry Collector | 4318 (HTTP), 4317 (gRPC), 8889 (its own exposition) | receives the OTLP push |

Prometheus scrapes two jobs on purpose:

* `caliper_demo_pull` — the application's own `/metrics`, scraped directly;
* `caliper_demo_otlp` — the same data pushed over OTLP to the collector and
  scraped from there.

Running both side by side is how you confirm the two paths agree.

The collector forwards to **Prometheus' own OTLP receiver**
(`/api/v1/otlp/v1/metrics`) rather than remote-write, because that is the only
path that carries an exponential histogram through as a Prometheus **native**
histogram. On that path `histogram_quantile(0.9, my_duration_milliseconds)`
works with no `_bucket` series at all.

## Demo

```sh
cd examples/demo
mix deps.get
mix run --no-halt
```

Synthetic HTTP, job and cache workloads through the whole pipeline, both sinks
enabled. `OTLP=0` disables the push sink. See `examples/demo/README.md` for the
verification transcript.

## Scrape configuration

```yaml
scrape_configs:
  - job_name: my_app
    scrape_interval: 15s
    static_configs:
      - targets: ["app-1:9568", "app-2:9568"]
```

With `auth: {:bearer, ...}` on the sink:

```yaml
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/metrics-token
```

A separate listener on 9568 means the metrics endpoint stays reachable when
the application endpoint is saturated — which is exactly when you need it.

## Debugging cardinality

```elixir
iex> Caliper.series_counts(MyApp.Metrics)
%{
  "my_app_http_requests_total" => 1947,
  "my_app_http_duration_milliseconds" => 1947,
  "my_app_signups_total" => 3
}
```

A metric at or near its `max_series:` cap logs a warning naming the metric and
the cap, and folds further label combinations into a `__other__` series rather
than dropping them — so the total stays correct while the breakdown degrades.

Seeing `__other__` in a dashboard means one of two things:

* a tag value fell outside its declared `values:` domain — usually a new enum
  member that the declaration has not caught up with;
* the metric hit `max_series:` — look for an unbounded tag.

In PromQL, the cardinality of a metric from the server's side:

```promql
count by (__name__) ({__name__=~"my_app_.+"})
topk(10, count by (__name__)({__name__=~"my_app_.+"}))
```

## Memory

Per series:

| Kind | Storage |
|---|---|
| counter, sum | one `:counters` cell per scheduler (8 bytes × schedulers) |
| gauge | one `:atomics` cell |
| histogram | one `:atomics` array: 8 header slots + buckets, ≈2.5 KB at the default millisecond window |

Plus one ETS index row and one catalog row per sparse series, each holding the
pre-rendered label binary and the pre-encoded OTLP attribute block.

A histogram with a wide range is the only thing here that is big. Narrow it
with `range:` and `scale:` when you have thousands of series of one.

## Cost of a scrape

A scrape walks the catalog, reads integers, and assembles iodata. It does not
copy an ETS table, aggregate raw samples, or run a regex. Measurements are in
`bench/README.md`; at 1 000 series it is around 66 ms, about half of
`telemetry_metrics_prometheus_core` and a quarter of `peep`.

The exposition is handed to the socket as iodata and built inside an ephemeral
`Task`, so the binary it touches is reclaimed when the task exits rather than
growing the connection process.

## Multiple reporters

Nothing stops you running two:

```elixir
children = [
  MyApp.Metrics,
  MyApp.InternalMetrics
]
```

Each owns its own storage, its own `:telemetry` handlers and its own sinks.
Useful to route a high-cardinality internal metric set to OTLP only, while the
public `/metrics` endpoint stays small.

## Shutting things off

```elixir
{MyApp.Metrics, drop_groups: [:live_view, :allocators]}
```

Drops whole integrations by group name without removing the declaration — the
fastest way to answer "is this metric the problem".

Per-metric routing:

```elixir
histogram :detailed, measure: :duration, sinks: [:otlp], doc: "..."
```

## Coming from prom_ex

The mapping is mostly mechanical:

| prom_ex | Caliper |
|---|---|
| `use PromEx, otp_app: :my_app` | `use Caliper, otp_app: :my_app` |
| `def plugins, do: [...]` | `integration Mod, opts` per line |
| `PromEx.Plugins.Beam` | `Caliper.Integrations.Beam` |
| `PromEx.Plugins.Phoenix` | `Caliper.Integrations.Phoenix` (+ `Plug` or `Bandit`) |
| `PromEx.Plugins.Ecto` | `Caliper.Integrations.Ecto` |
| `PromEx.Plugins.Oban` | `Caliper.Integrations.Oban` |
| `PromEx.Plug` | `Caliper.Sink.Prometheus.Plug` |
| `metrics_server: [port: 9568]` | `sink Caliper.Sink.Prometheus, port: 9568` |
| `drop_metrics_groups: [...]` | `drop_groups: [...]` at start |
| `def dashboards, do: [...]` + `priv/*.json.eex` | `mix caliper.dashboard` |

Metric **names will differ**: Caliper applies the OpenTelemetry/Prometheus
naming rules (unit word before the type suffix, `_total` on monotonic
counters), where prom_ex spells the unit into the metric name by hand. Expect
to update dashboard queries once; regenerate them instead.

Two prom_ex features have no direct equivalent. `Caliper.Grafana.upload/3`
covers dashboard upload; the lifecycle annotations do not, since they were tied
to prom_ex's own supervision tree, and marking a deploy is something a
deployment pipeline can do with one API call.

If prom_ex's curated dashboards and plugin set already fit your application,
there is no reason to move. Caliper is worth the migration when you need a
second sink, bound cardinality, or instrumentation of your own that is more
than a handful of metrics.
