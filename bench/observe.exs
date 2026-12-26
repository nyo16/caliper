# Per-event cost of an identical metric set across Caliper, Peep and
# telemetry_metrics_prometheus_core.
#
#   mix run bench/observe.exs
#   BENCH_PARALLEL=4 mix run bench/observe.exs
#   BENCH_PARALLEL=schedulers BENCH_CARDINALITY=100 mix run bench/observe.exs
#
# Every scenario records the same six metrics (2 counters, 1 sum, 1 gauge,
# 2 distributions) with the same three tags from the same measurement and
# metadata maps. Only the *event name* differs per scenario: all of these
# libraries attach to `:telemetry` by event name, so a shared name would make
# every `execute/3` drive all six storage backends at once.

require Logger
Logger.configure(level: :warning)

import Telemetry.Metrics

# -----------------------------------------------------------------------------
# Tag domains. Cardinality is the product of the three; the dense Caliper
# reporters need them at boot, which is the whole point of declaring them.
# -----------------------------------------------------------------------------

defmodule Bench.Domains do
  @moduledoc false

  def for_cardinality(1), do: %{methods: ["GET"], statuses: [200], routes: ["/"]}

  def for_cardinality(100),
    do: %{methods: ~w(GET POST), statuses: [200, 500], routes: routes(25)}

  def for_cardinality(10_000),
    do: %{
      methods: ~w(GET POST PUT PATCH DELETE),
      statuses: [200, 201, 400, 404, 500],
      routes: routes(400)
    }

  defp routes(n), do: Enum.map(1..n, &"/api/v1/resource/#{&1}")

  @doc "Every tag combination of a cardinality, in a stable order."
  def combinations(n) do
    %{methods: methods, statuses: statuses, routes: routes} = for_cardinality(n)

    for m <- methods, s <- statuses, r <- routes, do: {m, s, r}
  end
end

# -----------------------------------------------------------------------------
# Caliper: one integration with dynamic tags (sparse storage), one with
# enumerated tags (dense storage). Both declare the identical six metrics.
# -----------------------------------------------------------------------------

defmodule Bench.Caliper.Sparse do
  @moduledoc false
  use Caliper.Integration, name: :sparse, prefix: [:sparse]

  option(:event, required: true)

  event Keyword.fetch!(opts, :event) do
    tag(:method)
    tag(:status)
    tag(:route)

    counter(:requests, doc: "Requests started", max_series: 100_000)
    counter(:responses, doc: "Responses sent", max_series: 100_000)

    sum(:response_bytes,
      measure: :resp_bytes,
      unit: :byte,
      doc: "Bytes written",
      max_series: 100_000
    )

    gauge(:queue_depth, measure: :queue_depth, doc: "Queue depth", max_series: 100_000)

    histogram(:duration,
      measure: :duration,
      unit: {:native, :millisecond},
      doc: "Request duration",
      max_series: 100_000
    )

    histogram(:payload,
      measure: :resp_bytes,
      unit: :byte,
      doc: "Payload size",
      max_series: 100_000
    )
  end
end

defmodule Bench.Caliper.Dense do
  @moduledoc false
  use Caliper.Integration, name: :dense, prefix: [:dense]

  option(:event, required: true)
  option(:methods, required: true)
  option(:statuses, required: true)
  option(:routes, required: true)

  event Keyword.fetch!(opts, :event) do
    tag(:method, values: Keyword.fetch!(opts, :methods))
    tag(:status, values: Keyword.fetch!(opts, :statuses))
    tag(:route, values: Keyword.fetch!(opts, :routes))

    counter(:requests, doc: "Requests started")
    counter(:responses, doc: "Responses sent")
    sum(:response_bytes, measure: :resp_bytes, unit: :byte, doc: "Bytes written")
    gauge(:queue_depth, measure: :queue_depth, doc: "Queue depth")

    histogram(:duration,
      measure: :duration,
      unit: {:native, :millisecond},
      doc: "Request duration"
    )

    histogram(:payload, measure: :resp_bytes, unit: :byte, doc: "Payload size")
  end
end

defmodule Bench.Reporter.Sparse do
  @moduledoc false
  use Caliper, otp_app: :bench

  integration(Bench.Caliper.Sparse, event: [:bench, :sparse, :stop])
end

defmodule Bench.Reporter.Dense1 do
  @moduledoc false
  use Caliper, otp_app: :bench

  integration(Bench.Caliper.Dense,
    event: [:bench, :dense1, :stop],
    methods: Bench.Domains.for_cardinality(1).methods,
    statuses: Bench.Domains.for_cardinality(1).statuses,
    routes: Bench.Domains.for_cardinality(1).routes
  )
end

defmodule Bench.Reporter.Dense100 do
  @moduledoc false
  use Caliper, otp_app: :bench

  integration(Bench.Caliper.Dense,
    event: [:bench, :dense100, :stop],
    methods: Bench.Domains.for_cardinality(100).methods,
    statuses: Bench.Domains.for_cardinality(100).statuses,
    routes: Bench.Domains.for_cardinality(100).routes
  )
end

defmodule Bench.Reporter.Dense10k do
  @moduledoc false
  use Caliper, otp_app: :bench

  integration(Bench.Caliper.Dense,
    event: [:bench, :dense10k, :stop],
    methods: Bench.Domains.for_cardinality(10_000).methods,
    statuses: Bench.Domains.for_cardinality(10_000).statuses,
    routes: Bench.Domains.for_cardinality(10_000).routes
  )
end

# -----------------------------------------------------------------------------
# Peep and telemetry_metrics_prometheus_core: the same six metrics as
# `Telemetry.Metrics` definitions.
# -----------------------------------------------------------------------------

defmodule Bench.TM do
  @moduledoc false

  @tags [:method, :status, :route]

  # Peep buckets default to its DDSketch-ish exponential scheme; TMPC has no
  # default at all and refuses to start without explicit `le` boundaries.
  @le [1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000]

  def metrics(prefix, event, opts \\ []) do
    dist_opts = Keyword.get(opts, :distribution_options, [])

    [
      counter("#{prefix}.requests",
        event_name: event,
        measurement: :duration,
        tags: @tags
      ),
      counter("#{prefix}.responses",
        event_name: event,
        measurement: :duration,
        tags: @tags
      ),
      sum("#{prefix}.response_bytes",
        event_name: event,
        measurement: :resp_bytes,
        unit: :byte,
        tags: @tags
      ),
      last_value("#{prefix}.queue_depth",
        event_name: event,
        measurement: :queue_depth,
        tags: @tags
      ),
      distribution("#{prefix}.duration_milliseconds",
        event_name: event,
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: @tags,
        reporter_options: dist_opts
      ),
      distribution("#{prefix}.payload_bytes",
        event_name: event,
        measurement: :resp_bytes,
        unit: :byte,
        tags: @tags,
        reporter_options: dist_opts
      )
    ]
  end

  def le_buckets, do: @le
end

# -----------------------------------------------------------------------------
# Boot
# -----------------------------------------------------------------------------

boot = fn fun ->
  {us, result} = :timer.tc(fun)
  {result, us / 1000}
end

{_, sparse_ms} = boot.(fn -> Bench.Reporter.Sparse.start_link([]) end)
{_, dense1_ms} = boot.(fn -> Bench.Reporter.Dense1.start_link([]) end)
{_, dense100_ms} = boot.(fn -> Bench.Reporter.Dense100.start_link([]) end)
{_, dense10k_ms} = boot.(fn -> Bench.Reporter.Dense10k.start_link([]) end)

{_, peep_ets_ms} =
  boot.(fn ->
    Peep.start_link(
      name: :bench_peep_ets,
      metrics: Bench.TM.metrics("bench.peep_ets", [:bench, :peep_ets, :stop]),
      storage: {Peep.Storage.ETS, []}
    )
  end)

{_, peep_striped_ms} =
  boot.(fn ->
    Peep.start_link(
      name: :bench_peep_striped,
      metrics: Bench.TM.metrics("bench.peep_striped", [:bench, :peep_striped, :stop]),
      storage: {Peep.Storage.Striped, []}
    )
  end)

{_, tmpc_ms} =
  boot.(fn ->
    TelemetryMetricsPrometheus.Core.start_link(
      name: :bench_tmpc,
      metrics:
        Bench.TM.metrics("bench.tmpc", [:bench, :tmpc, :stop],
          distribution_options: [buckets: Bench.TM.le_buckets()]
        ),
      start_async: false
    )
  end)

# -----------------------------------------------------------------------------
# Inputs
# -----------------------------------------------------------------------------

native_ms = :erlang.convert_time_unit(1, :millisecond, :native)

payloads = fn cardinality ->
  cardinality
  |> Bench.Domains.combinations()
  |> Enum.with_index()
  |> Enum.map(fn {{method, status, route}, i} ->
    {%{
       duration: div(native_ms * (1 + rem(i * 7, 900)), 3),
       resp_bytes: 120 + rem(i * 37, 9_000),
       queue_depth: rem(i, 64)
     }, %{method: method, status: status, route: route}}
  end)
  |> List.to_tuple()
end

# Six handles per tag combination, hoisted exactly as application code would
# keep them in process state. Resolution happens here, once, not per event.
handles = fn reporter, cardinality ->
  cardinality
  |> Bench.Domains.combinations()
  |> Enum.map(fn {method, status, route} ->
    tags = [method: method, status: status, route: route]

    {Caliper.handle(reporter, :requests, tags), Caliper.handle(reporter, :responses, tags),
     Caliper.handle(reporter, :response_bytes, tags),
     Caliper.handle(reporter, :queue_depth, tags), Caliper.handle(reporter, :duration, tags),
     Caliper.handle(reporter, :payload, tags)}
  end)
  |> List.to_tuple()
end

cardinalities =
  case System.get_env("BENCH_CARDINALITY") do
    nil -> [1, 100, 10_000]
    list -> list |> String.split(",") |> Enum.map(&String.to_integer(String.trim(&1)))
  end

reporters = %{
  1 => {Bench.Reporter.Dense1, [:bench, :dense1, :stop]},
  100 => {Bench.Reporter.Dense100, [:bench, :dense100, :stop]},
  10_000 => {Bench.Reporter.Dense10k, [:bench, :dense10k, :stop]}
}

inputs =
  Map.new(cardinalities, fn n ->
    {reporter, dense_event} = Map.fetch!(reporters, n)
    p = payloads.(n)

    {h, handle_ms} = boot.(fn -> handles.(reporter, n) end)

    # Caliper picks dense or sparse storage per metric at registration: a tag
    # product above `Caliper.Metric.max_dense_size/0` stays sparse rather than
    # materializing series nobody will touch. Report which one this input got
    # instead of assuming the `values:` declaration decided it.
    storage =
      if Caliper.Plan.by_name(Caliper.Plan.fetch!(reporter), :requests).dense_size,
        do: "dense",
        else: "sparse (tag product above max_dense_size)"

    IO.puts(
      "prepared #{n} series (#{Float.round(handle_ms, 1)} ms to resolve #{n * 6} handles); " <>
        "enumerated-tag reporter storage: #{storage}"
    )

    {"#{n} series", %{n: n, payloads: p, handles: h, dense_event: dense_event}}
  end)

parallel =
  case System.get_env("BENCH_PARALLEL", "1") do
    "schedulers" -> System.schedulers_online()
    n -> String.to_integer(n)
  end

# -----------------------------------------------------------------------------

jobs = %{
  "baseline (pick payload, record nothing)" => fn %{payloads: p, n: n} ->
    {_meas, _meta} = elem(p, :rand.uniform(n) - 1)
    :ok
  end,
  "caliper telemetry (dynamic tags, sparse)" => fn %{payloads: p, n: n} ->
    {meas, meta} = elem(p, :rand.uniform(n) - 1)
    :telemetry.execute([:bench, :sparse, :stop], meas, meta)
  end,
  "caliper telemetry (enumerated tags)" => fn %{payloads: p, n: n, dense_event: event} ->
    {meas, meta} = elem(p, :rand.uniform(n) - 1)
    :telemetry.execute(event, meas, meta)
  end,
  "caliper hoisted handles" => fn %{payloads: p, n: n, handles: handles} ->
    i = :rand.uniform(n) - 1
    {meas, _meta} = elem(p, i)
    {requests, responses, bytes, depth, duration, payload} = elem(handles, i)

    Caliper.inc(requests)
    Caliper.inc(responses)
    Caliper.observe(bytes, meas.resp_bytes)
    Caliper.set(depth, meas.queue_depth)
    Caliper.observe(duration, meas.duration)
    Caliper.observe(payload, meas.resp_bytes)
  end,
  "peep (Storage.ETS)" => fn %{payloads: p, n: n} ->
    {meas, meta} = elem(p, :rand.uniform(n) - 1)
    :telemetry.execute([:bench, :peep_ets, :stop], meas, meta)
  end,
  "peep (Storage.Striped)" => fn %{payloads: p, n: n} ->
    {meas, meta} = elem(p, :rand.uniform(n) - 1)
    :telemetry.execute([:bench, :peep_striped, :stop], meas, meta)
  end,
  # TMPC appends one ETS row per distribution observation and only aggregates
  # at scrape time, so its table grows without bound during a run. Draining it
  # after the scenario keeps the benchmark from paging the machine out.
  "telemetry_metrics_prometheus_core" =>
    {fn %{payloads: p, n: n} ->
       {meas, meta} = elem(p, :rand.uniform(n) - 1)
       :telemetry.execute([:bench, :tmpc, :stop], meas, meta)
     end, after_scenario: fn _ -> TelemetryMetricsPrometheus.Core.scrape(:bench_tmpc) end}
}

IO.puts("""

boot (ms): caliper sparse #{Float.round(sparse_ms, 1)} | dense 1 #{Float.round(dense1_ms, 1)} \
| dense 100 #{Float.round(dense100_ms, 1)} | dense 10k #{Float.round(dense10k_ms, 1)} \
| peep ets #{Float.round(peep_ets_ms, 1)} | peep striped #{Float.round(peep_striped_ms, 1)} \
| tmpc #{Float.round(tmpc_ms, 1)}
schedulers online: #{System.schedulers_online()} | parallel: #{parallel}
""")

Benchee.run(jobs,
  inputs: inputs,
  warmup: 1,
  time: 3,
  memory_time: 2,
  parallel: parallel,
  print: [fast_warning: false],
  formatters: [{Benchee.Formatters.Console, extended_statistics: false}]
)
