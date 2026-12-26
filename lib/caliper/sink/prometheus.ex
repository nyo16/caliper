defmodule Caliper.Sink.Prometheus do
  @moduledoc """
  Prometheus / OpenMetrics text exposition.

  Pull-based: either mount `Caliper.Sink.Prometheus.Plug` in your own router, or
  let this sink start a standalone Bandit listener on its own port
  (`port: 9568`), which is what you want for a metrics endpoint that must stay
  reachable while the application endpoint is saturated.

  ## What makes rendering cheap

  Everything that can be precomputed was precomputed at registration:

    * the sanitized metric name, the `# HELP`/`# TYPE` block, and the `_total`
      and unit suffixes (`telemetry_metrics_prometheus_core` runs two regexes
      per metric per scrape; `peep` re-sanitizes the name every scrape);
    * the full `{label="value",...}` fragment per series, flattened to a binary
      so ETS shares it instead of copying it (both `peep` and TMPC re-sort,
      re-escape and rebuild every label set on every scrape);
    * the `le` ladder of every histogram.

  What is left per scrape is reading integers and rendering them into iodata.
  Nothing is concatenated into a binary until the socket write.
  """

  @behaviour Caliper.Sink

  alias Caliper.Histogram
  alias Caliper.Metric
  alias Caliper.Naming
  alias Caliper.Snapshot

  @impl true
  def name, do: :prometheus

  @impl true
  def capabilities, do: [:counter, :sum, :gauge, :histogram, :cumulative]

  @impl true
  def child_spec(reporter, opts) do
    case Keyword.get(opts, :port) do
      nil ->
        :ignore

      port ->
        unless Code.ensure_loaded?(Bandit) do
          raise ArgumentError,
                "Caliper.Sink.Prometheus was given `port: #{port}` but Bandit is not available. " <>
                  "Add {:bandit, \"~> 1.0\"} to your deps, or mount " <>
                  "Caliper.Sink.Prometheus.Plug in your own router instead."
        end

        plug_opts = [
          reporter: reporter,
          path: Keyword.get(opts, :path, "/metrics"),
          auth: Keyword.get(opts, :auth)
        ]

        Supervisor.child_spec(
          {Bandit,
           plug: {Caliper.Sink.Prometheus.Plug, plug_opts},
           scheme: Keyword.get(opts, :scheme, :http),
           port: port,
           ip: Keyword.get(opts, :ip, :any),
           startup_log: false},
          id: {__MODULE__, port}
        )
    end
  end

  @doc "Renders a snapshot as Prometheus text exposition."
  @spec render(Snapshot.t()) :: iodata()
  def render(%Snapshot{} = snapshot) do
    body =
      snapshot
      |> Snapshot.by_metric()
      |> Enum.map(fn {metric, series} ->
        [metric.prom_header | Enum.map(series, &sample(metric, &1))]
      end)

    [body, target_info(snapshot)]
  end

  defp sample(%Metric{kind: :histogram} = metric, %{point: {:histogram, read}, labels: labels}) do
    name = metric.prom_name
    {bucket_prefix, suffix_labels} = histogram_label_fragments(name, labels)

    buckets =
      read
      |> Histogram.le_buckets(metric.scale)
      |> Enum.map(fn {bound, count} ->
        [bucket_prefix, Naming.number(bound), "\"} ", Integer.to_string(count), ?\n]
      end)

    [
      buckets,
      [name, "_sum", suffix_labels, ?\s, Naming.number(read.sum * metric.scale), ?\n],
      [name, "_count", suffix_labels, ?\s, Integer.to_string(read.count), ?\n]
    ]
  end

  defp sample(%Metric{} = metric, %{point: {:scalar, value}, labels: labels}) do
    [metric.prom_name, labels, ?\s, Naming.number(export(value, metric.scale)), ?\n]
  end

  defp export(value, 1), do: value
  defp export(value, scale), do: value * scale

  # The pre-rendered label fragment is `{a="1",b="2"}` or "". `le` has to go
  # inside the braces, so splice it once per series rather than per bucket line.
  # An unlabelled series has no `{...}` to emit, so the suffix is empty rather
  # than a space: the callers already separate the name from the value with
  # one. Returning a space here produced `metric_sum  1.0` with two, which
  # Prometheus tolerates but OpenMetrics parsers do not.
  defp histogram_label_fragments(name, "") do
    {[name, "_bucket{le=\""], []}
  end

  defp histogram_label_fragments(name, labels) do
    inner = :binary.part(labels, 0, byte_size(labels) - 1)
    {[name, "_bucket", inner, ",le=\""], labels}
  end

  # Resource attributes become a constant-1 gauge, per the OTel/Prometheus
  # compatibility spec. This is what lets a Prometheus-scraped BEAM node and an
  # OTLP-pushed one carry the same `service.name` without duplicating it on
  # every series.
  defp target_info(%Snapshot{resource: resource}) when map_size(resource) == 0, do: []

  defp target_info(%Snapshot{resource: resource}) do
    labels =
      resource
      |> Enum.sort()
      |> Enum.map_intersperse(?,, fn {k, v} ->
        [Naming.label_key(k), "=\"", Naming.escape_label(v), ?"]
      end)

    [
      "# HELP target_info Target metadata\n",
      "# TYPE target_info gauge\n",
      "target_info{",
      labels,
      "} 1\n"
    ]
  end
end
