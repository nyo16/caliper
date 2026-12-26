defmodule Caliper.Grafana.PromQL do
  @moduledoc """
  PromQL fragments and Grafana unit ids derived from a `%Caliper.Metric{}`.

  Every query a dashboard needs is a function of the metric's exported name, its
  Prometheus type, its label keys and its unit — all of which are already on the
  struct. Nothing here is hand-written per metric, which is the whole point:
  prom_ex stores the same information a second time, as literal strings inside
  `.json.eex` templates that have to be edited whenever a metric changes.
  """

  alias Caliper.Metric
  alias Caliper.Naming

  # `$job` and `$instance` exist on every generated dashboard, so a tag that
  # happens to be called `job` or `instance` must not emit a second matcher for
  # the same label.
  @reserved ~w(job instance)

  @base ~s(job=~"$job", instance=~"$instance")

  @doc "The label-matcher braces for a metric, wired to the dashboard variables."
  @spec selector(Metric.t()) :: String.t()
  def selector(%Metric{} = metric) do
    matchers = Enum.map(tag_labels(metric), &~s(#{&1}=~"$#{&1}"))
    "{" <> Enum.join([@base | matchers], ", ") <> "}"
  end

  @doc """
  The metric's label keys as they appear in Prometheus, minus the reserved ones.

  These double as Grafana variable names, which is why they go through the same
  sanitizer the exporter uses.
  """
  @spec tag_labels(Metric.t()) :: [String.t()]
  def tag_labels(%Metric{tags: tags}) do
    tags
    |> Enum.map(&Naming.label_key/1)
    |> Enum.reject(&(&1 in @reserved))
    |> Enum.uniq()
  end

  @doc "`rate()` of a counter, aggregated away from `instance` but keeping the tags."
  @spec rate(Metric.t()) :: String.t()
  def rate(%Metric{} = metric) do
    aggregate(metric, "rate(#{metric.prom_name}#{selector(metric)}[$__rate_interval])")
  end

  @doc "The raw current value of a gauge, one series per instance."
  @spec value(Metric.t()) :: String.t()
  def value(%Metric{} = metric), do: "#{metric.prom_name}#{selector(metric)}"

  @doc "A `sum`-kind value, aggregated across instances."
  @spec total(Metric.t()) :: String.t()
  def total(%Metric{} = metric), do: aggregate(metric, value(metric))

  @doc "The `_bucket` series name of a histogram."
  @spec bucket(Metric.t()) :: String.t()
  def bucket(%Metric{} = metric), do: metric.prom_name <> "_bucket"

  @doc "A quantile over the bucket series, keeping the metric's tags."
  @spec quantile(Metric.t(), float()) :: String.t()
  def quantile(%Metric{} = metric, q) when is_float(q) do
    by = Enum.join(["le" | tag_labels(metric)], ", ")

    "histogram_quantile(#{q}, sum by (#{by}) " <>
      "(rate(#{bucket(metric)}#{selector(metric)}[$__rate_interval])))"
  end

  @doc "Bucket rates collapsed to `le` only, the shape Grafana's heatmap expects."
  @spec bucket_rate(Metric.t()) :: String.t()
  def bucket_rate(%Metric{} = metric) do
    "sum by (le) (rate(#{bucket(metric)}#{selector(metric)}[$__rate_interval]))"
  end

  @doc "Observation rate of a histogram, from its `_count` series."
  @spec count_rate(Metric.t()) :: String.t()
  def count_rate(%Metric{} = metric) do
    aggregate(metric, "rate(#{metric.prom_name}_count#{selector(metric)}[$__rate_interval])")
  end

  @doc "`{{tag}} / {{tag}}` legend, or the metric name when the metric has no tags."
  @spec legend(Metric.t()) :: String.t()
  def legend(%Metric{} = metric) do
    case tag_labels(metric) do
      [] -> metric.prom_name
      labels -> Enum.map_join(labels, " / ", &"{{#{&1}}}")
    end
  end

  @doc "Same legend, prefixed with a fixed label (used for the quantile series)."
  @spec legend(Metric.t(), String.t()) :: String.t()
  def legend(%Metric{} = metric, prefix) do
    case tag_labels(metric) do
      [] -> prefix
      labels -> prefix <> " " <> Enum.map_join(labels, " / ", &"{{#{&1}}}")
    end
  end

  # Counters and sums are additive, so collapsing `instance` is always valid.
  # Gauges are not, which is why `value/1` never aggregates.
  defp aggregate(metric, inner) do
    case tag_labels(metric) do
      [] -> "sum(#{inner})"
      labels -> "sum by (#{Enum.join(labels, ", ")}) (#{inner})"
    end
  end

  @doc """
  The Grafana unit id for a metric.

  Derived from the Prometheus unit word `Caliper.Naming.unit_info/1` already
  resolved, so a `unit: {:native, :millisecond}` histogram is labelled `ms`
  even though its measurements are stored in native time units.
  """
  @spec unit(Metric.t()) :: String.t()
  def unit(%Metric{unit: unit}) do
    {_scale, word, _ucum} = Naming.unit_info(unit)
    unit_id(word)
  end

  @doc """
  The unit of a `rate()` of this metric.

  Grafana has no generic "per second" variant of an arbitrary unit, so only the
  two that exist are used; everything else keeps the base unit.
  """
  @spec rate_unit(Metric.t()) :: String.t()
  def rate_unit(%Metric{} = metric) do
    case unit(metric) do
      "short" -> "ops"
      "bytes" -> "Bps"
      other -> other
    end
  end

  defp unit_id("seconds"), do: "s"
  defp unit_id("milliseconds"), do: "ms"
  defp unit_id("microseconds"), do: "µs"
  defp unit_id("nanoseconds"), do: "ns"
  defp unit_id("bytes"), do: "bytes"
  defp unit_id("kilobytes"), do: "deckbytes"
  defp unit_id("megabytes"), do: "decmbytes"
  defp unit_id("percent"), do: "percent"
  defp unit_id("ratio"), do: "percentunit"
  defp unit_id("hertz"), do: "hertz"
  defp unit_id("celsius"), do: "celsius"
  defp unit_id("joules"), do: "joule"
  defp unit_id("watts"), do: "watt"
  defp unit_id("volts"), do: "volt"
  defp unit_id("amperes"), do: "amp"
  defp unit_id(_), do: "short"
end
