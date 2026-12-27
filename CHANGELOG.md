# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.1] - 2026-12-27

### Fixed

- **`Caliper.Sink.ClickHouse` inserted nothing on default options.** It
  declared `gzip` to the server while sending uncompressed rows, because
  huginn's `:input_compression` *states* what the caller already compressed
  rather than compressing anything. Every insert failed with
  `inflate failed: data error` and no rows arrived. The sink now compresses
  the payload itself; `:compression` takes `:gzip` (default), `:deflate` or
  `:none`. The live tests passed `compression: ""`, which is exactly what hid
  it — they now run on defaults, and cover all three settings.
- **An observation outside a histogram's index window was counted but put in
  no bucket**, so an exponential point failed the data model's own invariant,
  `sum(bucket_counts) + zero_count == count`. This affected every push sink,
  not just ClickHouse: `le_buckets/2` already folded `underflow` and
  `overflow` into its first line and `+Inf`, but `otlp_buckets/1` dropped
  them. They now fold into the lowest and highest buckets, and
  `negative_count` folds into `zero_count`, which is the only place for it in
  a storage with no negative buckets.
- **A histogram `scale` outside `-10..20` is now rejected at registration.**
  The bucket index is `log2(v) * 2^scale`, which overflows `Int32` well
  before scale 28 and silently truncated the `offset` on the wire — moving
  the whole distribution to a different magnitude while every other field
  still looked correct. No consumer can read such a scale anyway: Prometheus
  caps native histograms at 8.
- `encoding: :clickhouse` on a Kafka or Pub/Sub sink is rejected at boot.
  Its payloads carry a destination table, so any other transport received a
  tuple where it expects bytes and failed on the first export instead of in
  configuration.
- A ClickHouse insert fault is keyed by table. Two missing tables fail with
  the same error code, and collapsing them into one fault reported the first
  and hid the second until the heartbeat.

### Changed

- `Caliper.Sink.ClickHouse`'s docs no longer claim retries are made safe by
  ClickHouse's insert deduplication. A resent export is not byte-identical —
  it is rebuilt from a newer snapshot — so deduplication does not apply. What
  does apply is the same all-or-nothing trade-off the Kafka and Pub/Sub sinks
  document: under `:delta`, tables that succeeded before a later one failed
  are counted twice, which is why `:cumulative` is the default.

## [0.7.0] - 2026-12-27

### Added

- **`Caliper.Sink.ClickHouse`** — writes metrics straight into ClickHouse
  over gRPC, through [huginn](https://hex.pm/packages/huginn), which is an
  optional dependency like `brod` and `pubsub_grpc`.

  It writes the four tables the OpenTelemetry Collector's
  `clickhouseexporter` creates, column for column:
  `otel_metrics_gauge`, `otel_metrics_sum`, `otel_metrics_histogram` and
  `otel_metrics_exponential_histogram`. Grafana's ClickHouse data source has
  a metrics browser that reads exactly those, so there is a working metrics
  UI with no SQL to write, and a deployment already storing Collector output
  gets one dataset instead of two. There is no `otel_metrics_summary`
  counterpart, because Caliper has no summary metric kind.

  Rows go out as `RowBinaryWithNamesAndTypes`, so the server checks every
  column name and declared type against the table before parsing a row. Bare
  `RowBinary` is positional, and a `Float64` and a `UInt64` are both eight
  little-endian bytes — a column reordered by someone else's migration would
  not fail, it would write plausible nonsense into the wrong column.

  The sink issues **no DDL**, ever. `mix caliper.clickhouse.ddl` prints the
  statements; applying them is yours. A metrics exporter holding `CREATE` and
  `ALTER` on the database it writes to is a privilege most operators will not
  grant, and a wrong automatic migration against months of history cannot be
  undone.

- `mix caliper.clickhouse.ddl`, and `docker/docker-compose.clickhouse.yml`
  as a separate overlay with the gRPC port enabled.

### Changed

- A payload may now carry a destination. `Caliper.Sink.Transport`'s `send/2`
  accepts `{tag, binary}` as well as `binary`, and `Caliper.Sink.Push` groups
  chunks by tag so one never mixes destinations. ClickHouse needs it — a
  single export writes to four tables and one `INSERT` addresses one — and
  nothing else changes: the existing encodings still hand over bare bytes.

## [0.6.0] - 2026-12-27

### Fixed

- **A metric with no declared unit no longer changes name depending on which
  sink carried it.** Its UCUM unit was `"1"`, and UCUM `1` is the
  dimensionless *ratio*, so a consumer applying the OpenTelemetry/Prometheus
  compatibility rules appends `_ratio` to it. The Prometheus sink, which
  derives its own suffix, did not. The same gauge was therefore
  `beam_resources_live` when scraped and `beam_resources_live_ratio` once it
  had been through a collector — and a dashboard from
  `mix caliper.dashboard`, which is generated from the Prometheus names,
  showed no data for those panels on the OTLP path. Unitless metrics now send
  no unit at all; `unit: :ratio` keeps UCUM `1`, where the appended `_ratio`
  is correct and matches the Prometheus sink.

  This renames series on the OTLP path. Affects every metric with no `unit:`
  — for a collector-fed Prometheus, `*_ratio` becomes the bare name. The
  Prometheus sink's own names are unchanged.

## [0.5.0] - 2026-12-26

### Added

- **`Caliper.Sink.Kafka`** — produces to a Kafka topic through `brod`, and
  **`Caliper.Sink.PubSub`** — publishes to Google Cloud Pub/Sub through
  `pubsub_grpc`. Both carry the same OTLP bytes the OTLP sink POSTs, so the
  collector's `kafka` and `googlecloudpubsub` receivers read them unchanged.
  A broker turns a collector outage into consumer lag rather than lost data.
- **`:encoding`** on both: `:otlp_proto` (default), `:otlp_json`, or `:avro`.
  `Caliper.Avro.Schema` is one record whose `value` is a union over `long`,
  `double`, `Histogram` and `ExponentialHistogram`, so all four metric kinds
  share one schema and one topic — the row shape a warehouse or a stream
  processor wants, and one a collector cannot read. `:avro_framing` selects
  OCF, Confluent or raw framing.
- **Three integrations**: `Brod`, `PubsubGrpc` and `GRPC`.
  - brod emits exactly one event, so produce latency and produce errors are
    not observable there at all; the integration says so rather than
    implying otherwise, and polls only reads that cost nothing.
  - The gRPC integration attaches to the client only: `grpc_core` documents
    five server events but nothing in the dependency tree can emit them.
- Kafka and a Pub/Sub emulator in `docker/docker-compose.yml`, both wired
  into the collector, so all three transports can be exercised locally.
- Screenshots of the generated dashboards in the README, carried in the Hex
  package so they render on HexDocs as well as GitHub.

### Fixed

- **`global_tags` were dropped by the `:otlp_json` and `:avro` encodings.**
  They are merged into the pre-rendered Prometheus labels and OTLP protobuf
  attributes, but not into the per-metric tag tuple the two new encoders
  rebuilt labels from — so a reporter tagged `env: "prod"` published series
  over Kafka or Pub/Sub that a consumer could not tell from staging's.
- A tag value that is not a binary could crash the export loop. Both new
  encoders called `to_string/1`, which raises on a tuple or map and renders a
  charlist as text, rather than the library's total `Naming.to_str/1`. The
  raise reached `Caliper.Sink.Push.export/1`, which has no rescue, so the
  sink died and took the delta checkpoint with it — and under `:delta` the
  next export emitted the whole cumulative value as one window.
- `Caliper.Sink.PubSub` now catches an exiting publisher the way the Kafka
  sink already did. `pubsub_grpc` converts a Gun connection exit into an
  error tuple but lets other exits propagate.
- **A `:delta` histogram no longer reports a lifetime `min`/`max`.** Every
  other field of a delta point is recovered by subtracting the previous
  export, but an extreme cannot be: storage keeps a lifetime one, and no
  arithmetic turns two lifetime minima into the minimum of the interval
  between them. A single fast request left `min` pinned for the process's
  life, so every later window claimed a figure it never observed. Both fields
  are optional in the data model precisely because a cumulative store cannot
  always supply them, and are now omitted under `:delta`. `count`, `sum` and
  the buckets still describe the window exactly.
- **The OTLP endpoint is redacted before it reaches a log line.** Fault lines
  name their destination, and a destination is the one piece of sink config
  that routinely carries a credential — both `https://user:token@host/…` and
  a signed URL with the key in the query string are accepted by collectors.
  Either was copied verbatim into whatever ships the application's logs,
  usually a system with a wider audience than its configuration. Scheme,
  host, port and path are kept; userinfo and query become `***`.

### Changed

- The chunking budget is now **measured** rather than assumed. It was the
  transport's limit less a fixed 4 KB allowance, which was wasteful for
  protobuf — where the envelope is tens of bytes — and wrong for a reporter
  whose resource attributes exceeded it: the budget would then be larger than
  the space actually available and every message would be rejected forever,
  with nothing in the code able to notice. The envelope is encoded once per
  export around an empty metric list and subtracted exactly.
- The final export on shutdown runs under a deadline (`:shutdown_timeout`,
  default 5s, `0` to skip). A supervisor gives a child bounded time to stop
  before killing it, and an export to a hung broker could exceed that, turning
  an orderly shutdown into a brutal kill of the subtree.
- Kafka and the Pub/Sub emulator moved to `docker/docker-compose.brokers.yml`,
  an overlay. Both are heavy — the emulator image alone is about 1 GB — and
  the collector's broker receivers exit at startup when their broker is
  unreachable, so the base stack had come to depend on brokers it does not
  need. The base file is now Prometheus, Grafana and an OTLP-only collector.
- Push sinks take a `:resource` option, merged over the reporter's resource.
  Two push sinks otherwise send byte-identical series, so a transport that
  stops delivering is indistinguishable from one that works.
- Every published port in the local stack binds `127.0.0.1` instead of
  `0.0.0.0`, and the long-running services carry `restart: unless-stopped`.
  Nothing in the stack authenticates: Prometheus exposes a lifecycle endpoint
  that reloads and shuts it down, Grafana grants Admin to anonymous visitors,
  and the broker overlay adds an unauthenticated PLAINTEXT Kafka listener. On
  a laptop joined to a café or conference network the default binding handed
  all of it to the subnet.
- A transport may implement `stale?/2` to say a failure means its state is
  unusable; the sink then discards it and reconnects rather than retrying
  against a `brod` client whose supervisor has given up.
- The export loop, delta checkpoint and fault collapsing shared by every push
  sink moved into `Caliper.Sink.Push`, with transports behind
  `Caliper.Sink.Transport`. The snapshot traversal and all delta arithmetic
  moved into `Caliper.Point`, so the three encodings cannot disagree about
  what a delta window is. Previously one copy; three would have been three
  chances to get the checkpoint rule wrong.
- An export larger than a broker's message limit is split at metric
  boundaries into several self-contained requests.

### Removed

- The unused `protobuf` dev/test dependency. Nothing referenced it — the OTLP
  encoder is verified by the hand-written reader in `test/support/pb_reader.ex`
  — and its `only:` restriction blocked resolving `pubsub_grpc`.
- `docker/grafana/dashboards/caliper-demo.json`, which queried the test
  suite's `caliper_demo_*` metric names rather than the demo app's `demo_*`
  ones. Anyone who ran the local stack got a dashboard of empty panels. The
  two generated dashboards replace it, and the test that guarded it now
  checks every provisioned dashboard instead of one fixture.

## [0.4.0] - 2026-12-26

### Changed

- **Breaking:** `beam_resource_count` and `beam_resource_limit` are now
  `beam_resources_live` and `beam_resources_limit`. `_count` is reserved for
  the companion series of a histogram or summary, and `promtool check
  metrics` rejects a gauge that ends in it.

### Fixed

- An unlabelled histogram rendered `metric_sum  1.0` with two spaces between
  the name and the value. Prometheus tolerates it; OpenMetrics parsers do
  not. Every histogram fixture in the suite carried labels, so the unlabelled
  branch was never exercised — found by smoke-testing the built package.

## [0.3.0] - 2026-12-26

### Changed

- **Breaking: the floor is now Elixir 1.19 and OTP 28**, up from 1.17 / 26.
  The OTLP sink compresses with `:zstd`, which is stdlib only from OTP 28; it
  previously probed for the module and fell back to gzip, and that fallback
  is now dead code and removed.

### Fixed

- `--warnings-as-errors` failed to compile on any OTP below 28, because the
  `:zstd` reference in the OTLP sink warns there even though the call was
  guarded at runtime. Resolved by the floor above.
- The `Distribution` tests failed wherever EPMD was not already running:
  `:net_kernel.start/2` needs it and will not start one, since the VM only
  spawns EPMD when it boots with `-name`/`-sname`, which `mix test` does not.
  CI now starts it, and the tests start it themselves and report a visible
  skip if distribution is still unavailable.

## [0.2.0] - 2026-12-26

### Added

- **AI/LLM integrations**: `Caliper.Integrations.ReqLLM`,
  `Caliper.Integrations.LangChain` and `Caliper.Integrations.Nous`. Latency,
  time-to-first-token, prompt/completion/cache tokens and cost, segmented by
  provider and model.

  All three carry token counts in telemetry *metadata* rather than
  measurements, so the token metrics read metadata through a `measure:`
  function; a provider that reports no usage records nothing rather than zero.

  A failed LangChain call returns `{:error, _}` and fires `:stop`, never
  `:exception`, so the error rate is the `result` tag on
  `langchain_llm_calls_total`. Per-chunk events are not attached in any of the
  three, and the Nous integration uses 11 of that library's 65 event names —
  its provider span duplicates the agent model span for the same HTTP call.

### Fixed

- A reporter leaked roughly 68 MB of literal memory per start.
  `:telemetry.persist/0` compiles every handler's config into a module, and
  `Caliper.Handler` embedded the whole metric plan in each event's config — so
  an integration with a dozen events wrote a dozen copies of every metric into
  that module, and each reporter start loaded a new version. Starting twenty
  reporters in one VM exhausted `literal_alloc` and took the node down.

  The plan is now read from `:persistent_term` per event, which is what
  `Caliper.inc/3` by name already did. Measured at 42 ns per event against a
  917 ns six-metric dispatch; allocation per event is unchanged.

### Changed

- Benchmark figures in `README.md` re-measured in one consistent run. The
  telemetry path reads 1.04 µs rather than 0.92 µs at one series, and peep's
  striped storage is ahead of Caliper under ten-writer contention (1.92 µs vs
  2.46 µs).

## [0.1.0] - 2026-12-26

First release. **The `v0.1.0` tag was deleted**: it predates the
`:telemetry.persist/0` memory fix below, so starting several reporters in one
VM exhausts `literal_alloc` and takes the node down. Use `0.2.0` or later.

### Added

#### Declaration

- `use Caliper` — a reporter that declares integrations, sinks and standalone
  metrics, and starts as a single child of your supervision tree.
- `use Caliper.Integration` — a DSL for reusable instrumentation:
  `option`, `event`, `poll`, `tag`, `keep`/`drop`, and the four metric kinds
  `counter`, `sum`, `gauge` and `histogram`. Blocks are rewritten to data at
  compile time, so `opts` stays in scope for runtime-dependent event names
  while the declaration stays inspectable.
- Tags declared once per block and shared by every metric in it. `from:`
  compiles to a nested map match rather than a closure; `values:` declares a
  tag's domain, which bounds cardinality and selects dense storage.
- Generated accessors: a literal metric name becomes
  `MyApp.Metrics.signups(plan: "pro")`, so a typo is a compile error, and the
  returned handle can be hoisted out of a hot path.

#### Storage

- Scalars in `:counters` slabs allocated with `[:write_concurrency]`, indexed
  by arithmetic when every tag has a declared domain — no ETS on the write
  path.
- Distributions in per-series `:atomics`: base-2 exponential buckets indexed
  from the IEEE exponent, with exact sum, min, max, and zero/negative counts.
  The export-scale bias is folded into the bucket index, so storage stays
  integer and export stays exact — sub-millisecond latencies do not round to
  zero.
- Cardinality bounded by construction: declared domains, a per-metric
  `max_series` cap, and an `__other__` overflow series instead of unbounded
  growth.

#### Sinks

- `Caliper.Sink.Prometheus` — text exposition, served by its own Bandit
  listener or mounted as a `Plug` in an existing endpoint.
- `Caliper.Sink.OTLP` — OTLP/HTTP protobuf with a hand-written encoder and no
  protobuf dependency. Cumulative or delta temporality, exponential or
  explicit histograms, gzip or zstd compression.
- `Caliper.Sink.StatsD` — StatsD and DogStatsD over UDP or a Unix datagram
  socket, packing lines into the fewest datagrams that fit the MTU.
- All three read the same storage; a metric is declared once and exported
  everywhere. `Caliper.Sink` is a public behaviour for writing more.
- Push sinks advance their delta checkpoint only on a successful send, so a
  collector outage costs a `:cumulative` sink resolution and a `:delta` sink
  nothing — the windows merge. Transport failures are reported once per
  distinct cause, with a recovery line, and never crash the application.

#### Integrations

Twenty-three, each with a generated reference page:

- **Web** — `Phoenix`, `Plug`, `Bandit`, `Cowboy`, `PhoenixLiveView`,
  `Absinthe`
- **Data** — `Ecto`, `DBConnection`, `Redix`, `Cachex`, `Nebulex`
- **Clients** — `Req`, `Finch`, `Tesla`, `Swoosh`
- **Jobs** — `Oban`, `Broadway`, `Quantum`
- **Platform** — `Beam`, `Logger`, `Distribution`, `Allocators`, `System`

- `Caliper.Req.attach/2` adds the call-level span Req does not emit, so a
  retried call is one measurement rather than N unrelated wire attempts, and
  `route` comes free from Req's own `path_params` template.

#### Tooling

- `mix caliper.dashboard` — a Grafana dashboard generated from the metric
  declarations: panels, PromQL, units, template variables and heatmaps.
  `--check` fails when a committed dashboard drifts.
- `mix caliper.docs` — the integration reference generated from the same
  declarations. `--check` fails when a page drifts.
- A local stack (`docker/docker-compose.yml`) with Prometheus, Grafana and an
  OpenTelemetry Collector, plus a runnable demo in `examples/demo`.

[Unreleased]: https://github.com/nyo16/caliper/compare/v0.7.1...HEAD
[0.7.1]: https://github.com/nyo16/caliper/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/nyo16/caliper/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/nyo16/caliper/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/nyo16/caliper/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/nyo16/caliper/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/nyo16/caliper/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/nyo16/caliper/releases/tag/v0.2.0
