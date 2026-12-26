defmodule Caliper.Grafana.Panel do
  @moduledoc """
  Builds the panels for one metric.

  A panel is fully determined by the metric's kind, unit, tags and doc, so this
  module is the only place a panel shape is written down — once per kind, not
  once per metric. prom_ex keeps ~440 KB of `.json.eex` saying the same thing
  per metric per dashboard.

  Panels come back without `id` or `gridPos`; `Caliper.Grafana` assigns those
  while laying the dashboard out.
  """

  alias Caliper.Grafana.PromQL
  alias Caliper.Metric

  @quantiles [{0.5, "p50"}, {0.9, "p90"}, {0.99, "p99"}]

  @doc "Every panel for one metric, in display order."
  @spec for_metric(Metric.t(), map()) :: [map()]
  def for_metric(%Metric{kind: :histogram} = metric, ds) do
    [quantiles(metric, ds), heatmap(metric, ds), throughput(metric, ds)]
  end

  def for_metric(%Metric{kind: :counter} = metric, ds), do: [rate(metric, ds)]

  def for_metric(%Metric{kind: :sum, monotonic: true} = metric, ds), do: [rate(metric, ds)]

  # A non-monotonic sum is an additive level (in-flight requests, queue depth),
  # so unlike a gauge it is safe to collapse across instances.
  def for_metric(%Metric{kind: :sum} = metric, ds) do
    [
      timeseries(metric, ds,
        title: title(metric),
        unit: PromQL.unit(metric),
        targets: [target(ds, PromQL.total(metric), PromQL.legend(metric))]
      )
    ]
  end

  def for_metric(%Metric{kind: :gauge, tags: []} = metric, ds), do: [stat(metric, ds)]

  def for_metric(%Metric{kind: :gauge} = metric, ds) do
    [
      timeseries(metric, ds,
        title: title(metric),
        unit: PromQL.unit(metric),
        targets: [target(ds, PromQL.value(metric), PromQL.legend(metric))]
      )
    ]
  end

  defp rate(metric, ds) do
    timeseries(metric, ds,
      title: title(metric) <> " rate",
      unit: PromQL.rate_unit(metric),
      min: 0,
      targets: [target(ds, PromQL.rate(metric), PromQL.legend(metric))]
    )
  end

  defp quantiles(metric, ds) do
    targets =
      for {q, label} <- @quantiles,
          do: target(ds, PromQL.quantile(metric, q), PromQL.legend(metric, label), label)

    timeseries(metric, ds,
      title: title(metric) <> " quantiles",
      unit: PromQL.unit(metric),
      min: 0,
      targets: targets
    )
  end

  defp throughput(metric, ds) do
    timeseries(metric, ds,
      title: title(metric) <> " throughput",
      unit: "ops",
      min: 0,
      targets: [target(ds, PromQL.count_rate(metric), PromQL.legend(metric))]
    )
  end

  defp heatmap(metric, ds) do
    %{
      "type" => "heatmap",
      "title" => title(metric) <> " distribution",
      "description" => description(metric),
      "datasource" => ds,
      "targets" => [
        ds
        |> target(PromQL.bucket_rate(metric), "{{le}}")
        |> Map.put("format", "heatmap")
      ],
      "options" => %{
        "calculate" => false,
        "cellGap" => 1,
        "color" => %{
          "mode" => "scheme",
          "scheme" => "Spectral",
          "steps" => 64,
          "reverse" => false,
          "exponent" => 0.5,
          "fill" => "dark-orange"
        },
        "exemplars" => %{"color" => "rgba(255,0,255,0.7)"},
        # Prometheus bucket counts arrive cumulative; Grafana 11 converts them
        # when the series carry `le`, which `bucket_rate/1` guarantees.
        "filterValues" => %{"le" => 1.0e-9},
        "legend" => %{"show" => true},
        "rowsFrame" => %{"layout" => "auto"},
        "tooltip" => %{"show" => true, "yHistogram" => true},
        "yAxis" => %{"axisPlacement" => "left", "unit" => PromQL.unit(metric)}
      }
    }
  end

  defp stat(metric, ds) do
    %{
      "type" => "stat",
      "title" => title(metric),
      "description" => description(metric),
      "datasource" => ds,
      "targets" => [target(ds, PromQL.value(metric), "{{instance}}")],
      "fieldConfig" => %{
        "defaults" => %{"unit" => PromQL.unit(metric), "color" => %{"mode" => "thresholds"}},
        "overrides" => []
      },
      "options" => %{
        "colorMode" => "value",
        "graphMode" => "area",
        "justifyMode" => "auto",
        "orientation" => "auto",
        "reduceOptions" => %{"calcs" => ["lastNotNull"], "fields" => "", "values" => false},
        "textMode" => "auto"
      }
    }
  end

  defp timeseries(metric, ds, opts) do
    defaults = %{
      "unit" => Keyword.fetch!(opts, :unit),
      "custom" => %{
        "drawStyle" => "line",
        "lineWidth" => 1,
        "fillOpacity" => 8,
        "showPoints" => "never",
        "pointSize" => 4,
        "spanNulls" => false,
        "axisPlacement" => "auto",
        "scaleDistribution" => %{"type" => "linear"}
      }
    }

    defaults =
      case Keyword.get(opts, :min) do
        nil -> defaults
        min -> Map.put(defaults, "min", min)
      end

    %{
      "type" => "timeseries",
      "title" => Keyword.fetch!(opts, :title),
      "description" => description(metric),
      "datasource" => ds,
      "targets" => Keyword.fetch!(opts, :targets),
      "fieldConfig" => %{"defaults" => defaults, "overrides" => []},
      "options" => %{
        "legend" => %{
          "displayMode" => "list",
          "placement" => "bottom",
          "showLegend" => true,
          "calcs" => []
        },
        "tooltip" => %{"mode" => "multi", "sort" => "desc"}
      }
    }
  end

  defp target(ds, expr, legend, ref_id \\ "A") do
    %{
      "datasource" => ds,
      "refId" => ref_id,
      "expr" => expr,
      "legendFormat" => legend,
      "range" => true,
      "editorMode" => "code"
    }
  end

  @doc "Human title for a metric: its declared name, not the exported one."
  @spec title(Metric.t()) :: String.t()
  def title(%Metric{ref_name: ref_name}) do
    ref_name
    |> Enum.map_join(" ", &String.replace(to_string(&1), "_", " "))
    |> upcase_first()
  end

  defp upcase_first(""), do: ""
  defp upcase_first(<<c::utf8, rest::binary>>), do: String.upcase(<<c::utf8>>) <> rest

  defp description(%Metric{} = metric) do
    doc = String.trim(metric.doc)
    series = "`#{metric.prom_name}` (#{metric.prom_kind})"

    if doc == "", do: series, else: doc <> "\n\n" <> series
  end
end
