# Sinks

A sink *reads* snapshots. It never owns storage and is never on the observe
path, so adding a second sink costs one periodic read — not a second copy of
every series (`metrics-rs` gives each exporter its own registry) and not a
second write per observation (`yabeda` loops over adapters inside `increment`).

```elixir
sink Caliper.Sink.Prometheus, port: 9568
sink Caliper.Sink.OTLP, endpoint: "http://otel-collector:4318"
sink Caliper.Sink.StatsD, host: "127.0.0.1", port: 8125, formatter: :datadog
```

Route individual metrics with `sinks:`:

```elixir
histogram :detailed_latency, measure: :duration, sinks: [:otlp], doc: "..."
```

---

## `Caliper.Sink.Prometheus`

Pull-based text exposition (`text/plain; version=0.0.4`).

| Option | Default | Meaning |
|---|---|---|
| `:port` | — | start a Bandit listener on this port; omit to serve from your own router |
| `:path` | `"/metrics"` | request path |
| `:scheme` | `:http` | `:http` or `:https` |
| `:ip` | `:any` | bind address |
| `:auth` | `nil` | `{:bearer, token}` or `{:basic, user, pass}`; either value may be `{:system, "VAR"}` |

A dedicated listener is the right default: a metrics endpoint matters most when
the application endpoint is saturated, and a separate acceptor pool keeps it
reachable. The scrape itself runs in an ephemeral `Task` so the exposition
binary is reclaimed when it exits rather than growing the connection process.

To mount it yourself instead:

```elixir
plug Caliper.Sink.Prometheus.Plug,
  reporter: MyApp.Metrics,
  path: "/metrics",
  auth: {:bearer, {:system, "METRICS_TOKEN"}}
```

### Histograms in the text format

The text exposition format cannot represent a native histogram, so exponential
histograms collapse onto a **fixed** `le` ladder (20 rungs by default,
`prom_buckets:` to change). Fixed matters: a ladder that moved with which
buckets happened to be non-empty would mint and retire series on every scrape
and make `histogram_quantile` interpolate across shifting boundaries.

### `target_info`

Resource attributes are exported as a constant-1 gauge named `target_info`,
per the OpenTelemetry/Prometheus compatibility spec, so a scraped node and an
OTLP-pushed one carry the same `service.name` without repeating it on every
series.

---

## `Caliper.Sink.OTLP`

Push over OTLP/HTTP + protobuf.

| Option | Default | Meaning |
|---|---|---|
| `:endpoint` | `http://localhost:4318` | `/v1/metrics` appended unless already present |
| `:headers` | `[]` | merged with `OTEL_EXPORTER_OTLP_HEADERS` |
| `:export_interval` | `10_000` | milliseconds |
| `:temporality` | `:cumulative` | or `:delta` |
| `:histograms` | `:exponential` | or `:explicit` |
| `:compression` | `:gzip` | `:gzip`, `:zstd` (OTP 28+), `:none` |
| `:timeout` | `10_000` | request timeout |

Environment variables honoured: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`,
`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS`.

`Caliper.Sink.OTLP.flush/1` exports immediately; it also exports on shutdown.

### Temporality

Storage is always cumulative — the only representation that survives a
concurrent reader without locking writers. `:delta` is computed at the sink by
subtracting the previous export, which is what every OpenTelemetry SDK does
internally and keeps the subtraction off the hot path. Delta windows tile
(`start` = the previous export's `time`); cumulative windows nest (`start` is
fixed at process start).

`:cumulative` is the default because it is the OTel exporter specification's
default and because Prometheus-backed collectors want it.

### Exponential vs explicit histograms

`:exponential` is lossless: the dense `:atomics` array *is* the OTLP
`offset + bucket_counts` representation. Prometheus 3's OTLP receiver turns it
into a native histogram, so `histogram_quantile(0.9, my_metric)` works without
any `_bucket` series at all.

Switch to `:explicit` for backends that cannot ingest exponential histograms —
notably the OpenTelemetry Collector's `prometheus` **text** exporter, which
drops them, because the text format cannot represent one. The explicit form is
derived from the same data and uses the same `le` ladder as the Prometheus
sink, so the two sinks agree.

### No gRPC, no generated protobuf

`opentelemetry_exporter` pulls eight transitive packages — an HTTP/2 server
stack, a process registry, a context library — to make one unary gRPC call that
nothing needs, since every collector accepts OTLP over HTTP on 4318 and the
Erlang SDK itself defaults to that transport.

The encoder here is hand-written iodata against frozen field numbers, with zero
runtime dependencies, and it emits **straight from storage**: a series'
attribute block is encoded once at series creation and spliced in as a binary
on every export forever after. Generated structs cannot do that. It is verified
both by an independent protobuf reader in the test suite and end to end against
a real collector.

---

## `Caliper.Sink.StatsD`

StatsD / DogStatsD over UDP or a Unix datagram socket.

| Option | Default | Meaning |
|---|---|---|
| `:host` / `:port` | `127.0.0.1:8125` | UDP target |
| `:socket_path` | — | a Unix datagram socket instead |
| `:formatter` | `:standard` | or `:datadog` |
| `:mtu` | `1432` | largest payload that fits an Ethernet frame unfragmented |
| `:export_interval` | `10_000` | milliseconds |
| `:prefix` | `""` | prepended to every metric name |

`TelemetryMetricsStatsd` sends one datagram per metric per telemetry event,
straight from the handler, and the usual mitigation — sampling — destroys the
shape of the distribution it is meant to preserve. This sink reads a snapshot
on a timer and packs lines into the fewest datagrams that fit the MTU.

Counters are deltas, computed from a single previous value per series rather
than a full shadow copy of the snapshot. Histograms are replayed one line per
non-empty `le` bucket, valued at the bucket's upper bound, with `|@<1/count>`
as the sample rate.

Plain StatsD has no tag syntax, so `:standard` folds tag values into the metric
name (`my_app.signups.pro`); `:datadog` uses the `|#plan:pro` suffix.

---

## When a push sink cannot reach its destination

Both push sinks export on a timer, so an outage that lasts minutes produces
hundreds of attempts. Logging each one turns a single incident into a wall of
identical lines — and if `Caliper.Integrations.Logger` is attached, into a
warning *rate* that looks like an application fault.

So both collapse: one warning for the first failure of a kind, nothing more
while the cause is unchanged, and one `info` on recovery carrying what was
missed.

```
[warning] Caliper OTLP: http://localhost:4318/v1/metrics unreachable: {:failed_connect, ...}
[info]    Caliper OTLP: http://localhost:4318/v1/metrics recovered after 48 failed exports over 240s
```

A *different* failure is never swallowed — a 503 that becomes a 429, or a
refused connection that becomes a timeout, logs again, because it is new
information about the collector. OTLP also repeats itself every five minutes
while a fault persists, so a permanently broken endpoint does not go silent.

The signature deliberately ignores the response body: a collector that echoes
a request id or timestamp in its error would otherwise make every failure look
new and defeat the collapsing.

Neither sink ever blocks or crashes the application on a transport failure.
Metrics continue to accumulate in storage, and the Prometheus pull endpoint
keeps serving, so a collector outage costs you the push stream and nothing
else.

### What an outage costs, by temporality

Storage is cumulative, and a push sink's only record of what the destination
has received is its **checkpoint** — `prev` plus `window_start`. That checkpoint
advances only on a successful send, which is what makes the cost of an outage
depend on temporality rather than on its length:

| | What a failed export costs |
|---|---|
| `:cumulative` → OTLP | **Resolution only.** The next payload restates the absolute value since `start_time`, so it subsumes everything missed. A backend computing `rate()` across the gap still gets the right answer. |
| `:delta` → OTLP | **Nothing.** The checkpoint does not advance, so the next export diffs against the same `prev` and reuses the same `window_start`: the two windows merge into one wider window carrying the sum. Delta windows must tile without gaps, and this is exactly that. |
| StatsD | **Nothing the socket rejected.** Packets are committed individually, so a partial flush neither drops the rejected series nor resends the accepted ones. |
| Prometheus pull | **Nothing.** Storage *is* the buffer. |

Memory does not grow with outage length in any of these: the checkpoint holds
one entry per series whether the destination is up or down. There is no queue
to bound and nothing to drop.

### Why there is no disk buffer

A durable spool — `:disk_log` or an append-only file of encoded payloads — is
the usual answer to "what if the collector is down", and it is the wrong one
here.

The only data it could add is what was lost to a **VM restart**, because the
table above covers everything else. And a restart loses the counters
themselves, not just the queue: the spool would hold at most one export
interval of history whose series no longer exist in storage.

Worse, replaying it is usually rejected. Prometheus disables out-of-order
ingestion by default (`storage.tsdb.out_of_order_time_window: 0`), so
back-dated cumulative points from a spool are dropped on arrival — the buffer
costs you fsyncs and gives you nothing.

`:disk_log` in particular would be the wrong mechanism even if the goal were
right. It wraps each item in Erlang's external term format, and our payload is
*already* a serialized protobuf binary, so every byte is encoded twice; a bad
shutdown triggers a repair pass that scans the whole file at startup; and all
writes serialize through one process, which is the opposite of what the rest
of this library does. A length-prefixed append-only file would beat it on
every axis.

If you genuinely need delivery guarantees across application restarts, that
belongs in a **collector sidecar**, not in the application: the OpenTelemetry
Collector's `file_storage` extension gives `sending_queue` a persistent spool,
survives your app's restarts independently, and is already designed for the
retry and back-pressure semantics this would otherwise reimplement. Point
`Caliper.Sink.OTLP` at `localhost` and let the sidecar own durability.

---

## Writing a sink

```elixir
defmodule MyApp.CustomSink do
  @behaviour Caliper.Sink

  @impl true
  def name, do: :custom

  @impl true
  def capabilities, do: [:counter, :sum, :gauge, :histogram, :cumulative]

  @impl true
  def child_spec(reporter, opts) do
    Supervisor.child_spec({__MODULE__.Worker, [reporter: reporter] ++ opts}, id: {__MODULE__, reporter})
  end
end
```

Then read snapshots on whatever schedule you like:

```elixir
snapshot = Caliper.Snapshot.take(reporter, sink: :custom)

for {metric, series} <- Caliper.Snapshot.by_metric(snapshot) do
  for %{point: point, tags: tags, labels: labels, attrs: attrs} <- series do
    case point do
      {:scalar, value} -> ...
      {:histogram, read} -> ...   # %{count:, sum:, min:, max:, buckets:, scheme:, ...}
    end
  end
end
```

`sink: :custom` restricts the walk to metrics routed to you, so a metric marked
`sinks: [:otlp]` is never even read.

### Capabilities

`capabilities/0` declares which metric kinds and temporalities the sink can
represent. A metric routed to a sink that cannot represent it raises **at boot**,
naming both — rather than being silently logged and dropped at the first scrape,
which is what `peep` and `telemetry_metrics_prometheus_core` do with
`summary`.

### Snapshot shape

| Field | Meaning |
|---|---|
| `:metric` | the full `%Caliper.Metric{}` — name, kind, unit, scale, doc, tags |
| `:tags` | the raw tag-value tuple |
| `:labels` | pre-rendered `{k="v",...}` binary for text formats |
| `:attrs` | pre-encoded OTLP `KeyValue` block |
| `:point` | `{:scalar, number}` or `{:histogram, map}` |

`:labels` and `:attrs` are built once, at series creation, and flattened to
binaries so ETS shares them on read instead of copying. If your format needs
something else, derive it from `:tags` and `metric.tags` and cache it yourself.
