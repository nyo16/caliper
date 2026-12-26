# Export-path cost at 100 / 1 000 / 10 000 series.
#
#   mix run bench/scrape.exs
#
# Each iteration renders the full exposition the way an HTTP handler would:
# a single binary body. Before every iteration (outside the measurement, via
# Benchee's `before_each` hook) one fresh sample per series is recorded, so the
# scrape reflects a steady event stream rather than a frozen table. That matters
# for telemetry_metrics_prometheus_core, which stores raw distribution samples
# and only aggregates them when scraped.

require Logger
Logger.configure(level: :warning)

import Telemetry.Metrics

defmodule Bench.Scrape.Integration do
  @moduledoc false
  use Caliper.Integration, name: :scrape, prefix: [:scrape]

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

for {module, event} <- [
      {Bench.Scrape.R100, [:bench, :scrape100, :stop]},
      {Bench.Scrape.R1k, [:bench, :scrape1k, :stop]},
      {Bench.Scrape.R10k, [:bench, :scrape10k, :stop]}
    ] do
  Module.create(
    module,
    quote do
      use Caliper, otp_app: :bench

      integration(Bench.Scrape.Integration, event: unquote(event))
    end,
    Macro.Env.location(__ENV__)
  )
end

defmodule Bench.Scrape.TM do
  @moduledoc false

  @tags [:method, :status, :route]
  @le [1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000]

  def metrics(prefix, event, dist_opts \\ []) do
    [
      counter("#{prefix}.requests", event_name: event, measurement: :duration, tags: @tags),
      counter("#{prefix}.responses", event_name: event, measurement: :duration, tags: @tags),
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

native_ms = :erlang.convert_time_unit(1, :millisecond, :native)

payloads = fn n ->
  Enum.map(0..(n - 1), fn i ->
    {%{
       duration: div(native_ms * (1 + rem(i * 7, 900)), 3),
       resp_bytes: 120 + rem(i * 37, 9_000),
       queue_depth: rem(i, 64)
     },
     %{
       method: Enum.at(~w(GET POST PUT DELETE), rem(i, 4)),
       status: Enum.at([200, 201, 404, 500], rem(div(i, 4), 4)),
       route: "/api/v1/resource/#{div(i, 16)}"
     }}
  end)
end

setups = %{
  100 => %{
    caliper: {Bench.Scrape.R100, [:bench, :scrape100, :stop]},
    peep: {:bench_scrape_peep_100, [:bench, :scrape_peep_100, :stop]},
    tmpc: {:bench_scrape_tmpc_100, [:bench, :scrape_tmpc_100, :stop]}
  },
  1_000 => %{
    caliper: {Bench.Scrape.R1k, [:bench, :scrape1k, :stop]},
    peep: {:bench_scrape_peep_1k, [:bench, :scrape_peep_1k, :stop]},
    tmpc: {:bench_scrape_tmpc_1k, [:bench, :scrape_tmpc_1k, :stop]}
  },
  10_000 => %{
    caliper: {Bench.Scrape.R10k, [:bench, :scrape10k, :stop]},
    peep: {:bench_scrape_peep_10k, [:bench, :scrape_peep_10k, :stop]},
    tmpc: {:bench_scrape_tmpc_10k, [:bench, :scrape_tmpc_10k, :stop]}
  }
}

cardinalities =
  case System.get_env("BENCH_CARDINALITY") do
    nil -> [100, 1_000, 10_000]
    list -> list |> String.split(",") |> Enum.map(&String.to_integer(String.trim(&1)))
  end

inputs =
  Map.new(cardinalities, fn n ->
    %{
      caliper: {reporter, cal_event},
      peep: {peep_name, peep_event},
      tmpc: {tmpc_name, tmpc_event}
    } =
      Map.fetch!(setups, n)

    {:ok, _} = reporter.start_link([])

    {:ok, _} =
      Peep.start_link(
        name: peep_name,
        metrics: Bench.Scrape.TM.metrics("bench.peep", peep_event),
        storage: {Peep.Storage.ETS, []}
      )

    {:ok, _} =
      TelemetryMetricsPrometheus.Core.start_link(
        name: tmpc_name,
        metrics:
          Bench.Scrape.TM.metrics("bench.tmpc", tmpc_event, buckets: Bench.Scrape.TM.le_buckets()),
        start_async: false
      )

    p = payloads.(n)

    emit = fn event ->
      Enum.each(p, fn {meas, meta} -> :telemetry.execute(event, meas, meta) end)
    end

    emit.(cal_event)
    emit.(peep_event)
    emit.(tmpc_event)

    {"#{n} series",
     %{
       reporter: reporter,
       peep: peep_name,
       tmpc: tmpc_name,
       cal_event: cal_event,
       peep_event: peep_event,
       tmpc_event: tmpc_event,
       emit: emit
     }}
  end)

caliper_scrape = fn reporter -> reporter |> Caliper.scrape() |> IO.iodata_to_binary() end

peep_scrape = fn name ->
  name |> Peep.get_all_metrics() |> Peep.Prometheus.export() |> IO.iodata_to_binary()
end

tmpc_scrape = fn name ->
  name |> TelemetryMetricsPrometheus.Core.scrape() |> IO.iodata_to_binary()
end

IO.puts("\nexposition size (bytes), and series/lines produced:\n")

for {label, input} <- Enum.sort_by(inputs, fn {label, _} -> String.length(label) end) do
  cal = caliper_scrape.(input.reporter)
  peep = peep_scrape.(input.peep)
  tmpc = tmpc_scrape.(input.tmpc)

  lines = fn body -> body |> String.split("\n", trim: true) |> length() end

  IO.puts(
    "  #{String.pad_trailing(label, 12)} caliper #{String.pad_leading(Integer.to_string(byte_size(cal)), 9)} B " <>
      "(#{lines.(cal)} lines) | peep #{String.pad_leading(Integer.to_string(byte_size(peep)), 9)} B " <>
      "(#{lines.(peep)} lines) | tmpc #{String.pad_leading(Integer.to_string(byte_size(tmpc)), 9)} B " <>
      "(#{lines.(tmpc)} lines)"
  )
end

IO.puts("")

Benchee.run(
  %{
    "caliper" =>
      {fn input -> caliper_scrape.(input.reporter) end,
       before_each: fn input ->
         input.emit.(input.cal_event)
         input
       end},
    "peep" =>
      {fn input -> peep_scrape.(input.peep) end,
       before_each: fn input ->
         input.emit.(input.peep_event)
         input
       end},
    "telemetry_metrics_prometheus_core" =>
      {fn input -> tmpc_scrape.(input.tmpc) end,
       before_each: fn input ->
         input.emit.(input.tmpc_event)
         input
       end}
  },
  inputs: inputs,
  warmup: 1,
  time: 3,
  memory_time: 2,
  print: [fast_warning: false],
  formatters: [{Benchee.Formatters.Console, extended_statistics: false}]
)
