defmodule Caliper.OTLP.Json do
  @moduledoc false
  # OTLP/JSON encoding: the protobuf JSON mapping of
  # `ExportMetricsServiceRequest`.
  #
  # The same structure the protobuf encoder writes, in the representation the
  # OpenTelemetry Collector calls `otlp_json`. It exists for consumers that
  # cannot decode protobuf — a `jq` in a shell, a log pipeline, a Kafka topic
  # someone reads by eye — and it costs roughly four times the bytes, which
  # is why it is not the default anywhere.
  #
  # Two details of the JSON mapping that are easy to get wrong and that
  # consumers do enforce:
  #
  #   * 64-bit integers are **strings**, because JSON numbers are doubles and
  #     a nanosecond timestamp does not survive one. This applies to
  #     timestamps, `asInt` and every bucket count.
  #   * Field names are lowerCamelCase.
  #
  # The snapshot traversal and all delta arithmetic live in `Caliper.Point`.

  alias Caliper.Metric
  alias Caliper.Naming
  alias Caliper.Point
  alias Caliper.Snapshot

  # AGGREGATION_TEMPORALITY_DELTA / _CUMULATIVE
  @delta 1
  @cumulative 2

  # Each metric is encoded to iodata here rather than left as a map, so that
  # the push loop can size a chunk with `IO.iodata_length/1` exactly as it
  # does for protobuf and Avro. Leaving maps would mean encoding once to
  # measure and again to send.
  @spec encode(Snapshot.t(), map()) :: {[iodata()], map()}
  def encode(%Snapshot{} = snapshot, state) do
    temporality = if state.temporality == :delta, do: @delta, else: @cumulative
    {grouped, prev} = Point.take(snapshot, state)

    encoded =
      Enum.map(grouped, fn {metric, points} ->
        metric |> metric(points, temporality) |> JSON.encode_to_iodata!()
      end)

    {encoded, prev}
  end

  @doc """
  Wraps already-encoded metrics in the request envelope.

  Built as iodata around the pre-encoded metric objects rather than by
  encoding one big map, so no metric is serialized twice.
  """
  @spec request(map(), {String.t(), String.t()}, [iodata()]) :: iodata()
  def request(resource, {scope_name, scope_version}, metrics) do
    [
      ~s({"resourceMetrics":[{"resource":{"attributes":),
      # Resource values come straight from user configuration and are not
      # pre-normalized the way a point's labels are, so they are converted
      # here. `stringValue` must be a string even when the value is a number.
      JSON.encode_to_iodata!(
        attributes(Enum.map(resource, fn {k, v} -> {k, Naming.to_str(v)} end))
      ),
      ~s(},"scopeMetrics":[{"scope":),
      JSON.encode_to_iodata!(%{"name" => scope_name, "version" => scope_version}),
      ~s(,"metrics":[),
      Enum.intersperse(metrics, ?,),
      ~s(]}]}]})
    ]
  end

  defp metric(%Metric{} = m, points, temporality) do
    base = %{"name" => m.otlp_name, "description" => m.doc || "", "unit" => m.otlp_unit || ""}

    Map.merge(base, body(m, points, temporality))
  end

  defp body(%Metric{kind: :gauge}, points, _temporality),
    do: %{"gauge" => %{"dataPoints" => Enum.map(points, &number/1)}}

  defp body(%Metric{kind: kind} = m, points, temporality) when kind in [:counter, :sum] do
    %{
      "sum" => %{
        "dataPoints" => Enum.map(points, &number/1),
        "aggregationTemporality" => temporality,
        "isMonotonic" => m.monotonic == true
      }
    }
  end

  defp body(%Metric{kind: :histogram}, [%{value: {:exponential, _}} | _] = points, temporality) do
    %{
      "exponentialHistogram" => %{
        "dataPoints" => Enum.map(points, &exp_histogram/1),
        "aggregationTemporality" => temporality
      }
    }
  end

  defp body(%Metric{kind: :histogram}, points, temporality) do
    %{
      "histogram" => %{
        "dataPoints" => Enum.map(points, &histogram/1),
        "aggregationTemporality" => temporality
      }
    }
  end

  defp number(%{value: value} = point) do
    point
    |> stamps()
    |> Map.put(key_for(value), scalar(value))
  end

  defp key_for({:int, _}), do: "asInt"
  defp key_for({:double, _}), do: "asDouble"

  # `asInt` is int64, so it is a string; `asDouble` is a JSON number.
  defp scalar({:int, v}), do: Integer.to_string(v)
  defp scalar({:double, v}), do: v

  defp histogram(%{value: {:histogram, h}} = point) do
    point
    |> stamps()
    |> Map.merge(%{
      "count" => Integer.to_string(h.count),
      "sum" => h.sum * 1.0,
      "explicitBounds" => Enum.map(h.bounds, &(&1 * 1.0)),
      "bucketCounts" => Enum.map(h.counts, &Integer.to_string/1)
    })
    |> put_bounds(h)
  end

  defp exp_histogram(%{value: {:exponential, h}} = point) do
    point
    |> stamps()
    |> Map.merge(%{
      "count" => Integer.to_string(h.count),
      "sum" => h.sum * 1.0,
      "scale" => h.scale,
      "zeroCount" => Integer.to_string(h.zero_count),
      "positive" => %{
        "offset" => h.offset,
        "bucketCounts" => Enum.map(h.counts, &Integer.to_string/1)
      }
    })
    |> put_bounds(h)
  end

  # `min` and `max` are optional in the data model, and omitting them is not
  # the same as sending zero.
  defp put_bounds(map, %{min: nil, max: nil}), do: map
  defp put_bounds(map, %{min: min, max: nil}), do: Map.put(map, "min", min * 1.0)
  defp put_bounds(map, %{min: nil, max: max}), do: Map.put(map, "max", max * 1.0)

  defp put_bounds(map, %{min: min, max: max}),
    do: Map.merge(map, %{"min" => min * 1.0, "max" => max * 1.0})

  defp stamps(%{labels: labels, start: start, time: time}) do
    %{
      "startTimeUnixNano" => Integer.to_string(start),
      "timeUnixNano" => Integer.to_string(time),
      "attributes" => attributes(labels)
    }
  end

  # Values arrive already normalized by `Caliper.Point`, which uses the
  # library's total `Naming.to_str/1`. Calling `to_string/1` here would
  # reintroduce a raise on a tuple-valued tag.
  defp attributes(pairs) do
    for {k, v} <- pairs do
      %{"key" => Naming.to_str(k), "value" => %{"stringValue" => v}}
    end
  end
end
