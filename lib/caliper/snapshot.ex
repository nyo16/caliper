defmodule Caliper.Snapshot do
  @moduledoc """
  The neutral read model every sink consumes.

  One storage, many sinks. `metrics-rs` gives each exporter its own registry, so
  installing both a Prometheus and a StatsD exporter doubles both the memory and
  the per-observation work; `yabeda` writes to every adapter on every
  `increment`. Caliper writes once into shared memory and lets sinks *read*,
  so adding the OTLP sink alongside the Prometheus one costs nothing on the
  observe path.

  A snapshot is produced by walking the catalog table and reading the slabs. It
  never copies an ETS table wholesale (`peep` calls `:ets.tab2list/1` once per
  scheduler per scrape) and never aggregates raw samples
  (`telemetry_metrics_prometheus_core` sorts every observation at scrape time).
  """

  import Caliper.Plan, only: [plan: 1]

  alias Caliper.Histogram
  alias Caliper.Metric

  @gauge_unset Caliper.Store.gauge_unset()

  defstruct [
    :name,
    :time_unix_nano,
    :start_time_unix_nano,
    :resource,
    global_tags: [],
    series: []
  ]

  @type point ::
          {:scalar, number()}
          | {:histogram, map()}

  @type series :: %{
          metric: Metric.t(),
          tags: tuple(),
          labels: binary(),
          attrs: iodata(),
          point: point()
        }

  @type t :: %__MODULE__{
          name: atom(),
          time_unix_nano: integer(),
          start_time_unix_nano: integer(),
          resource: map(),
          global_tags: [{atom(), String.t()}],
          series: [series()]
        }

  @doc """
  Reads the whole reporter.

  `:only` restricts the walk to metrics routed to a given sink, so a StatsD sink
  that was told `except: [:beam_detail]` never pays to read those series.
  """
  @spec take(atom() | Caliper.Plan.t(), keyword()) :: t()
  def take(name, opts \\ [])

  def take(name, opts) when is_atom(name), do: take(Caliper.Plan.fetch!(name), opts)

  def take(
        plan(
          name: name,
          metrics: metrics,
          catalog_tab: tab,
          resource: resource,
          global_tags: global_tags,
          started_at: started
        ),
        opts
      ) do
    sink = Keyword.get(opts, :sink)

    series =
      tab
      |> :ets.tab2list()
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.reduce([], fn {_sid, metric_id, handle, tags, labels, attrs}, acc ->
        metric = elem(metrics, metric_id)

        if routed?(metric, sink) do
          case read_point(metric, handle) do
            :empty ->
              acc

            point ->
              [%{metric: metric, tags: tags, labels: labels, attrs: attrs, point: point} | acc]
          end
        else
          acc
        end
      end)
      |> Enum.reverse()

    # `series.labels` and `series.attrs` already have the global tags spliced
    # in, but `series.tags` is the dense per-metric tuple and never did. An
    # encoder that rebuilds labels from `tags` therefore has to merge them
    # itself, so they travel with the snapshot rather than being looked up.
    %__MODULE__{
      name: name,
      time_unix_nano: System.system_time(:nanosecond),
      start_time_unix_nano: started,
      resource: resource,
      global_tags: global_tags,
      series: series
    }
  end

  defp routed?(_metric, nil), do: true
  defp routed?(%Metric{sinks: :all}, _sink), do: true
  defp routed?(%Metric{sinks: sinks}, sink), do: sink in sinks

  defp read_point(%Metric{kind: :histogram, hist: scheme, sum_scale: s}, {ref, _}) do
    case Histogram.read(ref, scheme, s) do
      %{count: 0} -> :empty
      read -> {:histogram, read}
    end
  end

  defp read_point(%Metric{kind: :gauge, sum_scale: s}, {ref, idx}) do
    case :atomics.get(ref, idx) do
      raw when raw == @gauge_unset -> :empty
      raw -> {:scalar, descale(raw, s)}
    end
  end

  defp read_point(%Metric{kind: kind, sum_scale: s}, {ref, idx}) when kind in [:counter, :sum] do
    {:scalar, descale(:counters.get(ref, idx), s)}
  end

  defp descale(raw, 1), do: raw
  defp descale(raw, scale), do: raw / scale

  @doc """
  Groups a snapshot's series into metric *families*, preserving declaration order.

  The grouping key is the exported name, not the metric id. Two declarations can
  legitimately share a name while being sourced from different events — Oban's
  success and failure counters, for instance — and both wire formats forbid the
  result of grouping them separately: Prometheus rejects a scrape with two
  `# HELP`/`# TYPE` blocks for one name, and OTLP says a producer "SHOULD
  prevent multiple Metric identities for a given name with the same Resource and
  Scope".

  `Caliper.Reporter` has already rejected same-name declarations with
  conflicting types at boot, so every group here is internally consistent. Where
  descriptions differ, the longest wins, per the OpenTelemetry data model.
  """
  @spec by_metric(t()) :: [{Metric.t(), [series()]}]
  def by_metric(%__MODULE__{series: series}) do
    series
    |> Enum.group_by(& &1.metric.prom_name)
    |> Enum.sort_by(fn {_name, group} -> Enum.min_by(group, & &1.metric.id).metric.id end)
    |> Enum.map(fn {_name, group} -> {representative(group), group} end)
  end

  defp representative(group) do
    group
    |> Enum.map(& &1.metric)
    |> Enum.max_by(&byte_size(&1.doc))
  end
end
