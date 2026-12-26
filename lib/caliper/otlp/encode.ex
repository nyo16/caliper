defmodule Caliper.OTLP.Encode do
  @moduledoc false
  # Renders `Caliper.Point`s as OTLP protobuf metric messages.
  #
  # Separate from the sinks because every push sink can encode this way and
  # differs only in where the bytes go: the HTTP sink POSTs them, the Kafka
  # sink produces them to a topic, the Pub/Sub sink publishes them.
  #
  # The snapshot traversal and all delta arithmetic live in `Caliper.Point`,
  # so this module only maps an already-resolved point onto the wire.

  alias Caliper.Metric
  alias Caliper.OTLP.Proto
  alias Caliper.Point
  alias Caliper.Snapshot

  @spec encode(Snapshot.t(), map()) :: {[iodata()], map()}
  def encode(%Snapshot{} = snapshot, state) do
    temporality = Proto.temporality(state.temporality)
    {grouped, prev} = Point.take(snapshot, state)

    {Enum.map(grouped, fn {metric, points} -> wrap(metric, points, temporality) end), prev}
  end

  defp wrap(%Metric{kind: :gauge} = m, points, _temporality),
    do: Proto.metric_gauge(m.otlp_name, m.doc, m.otlp_unit, Enum.map(points, &number/1))

  defp wrap(%Metric{kind: kind} = m, points, temporality) when kind in [:counter, :sum] do
    Proto.metric_sum(
      m.otlp_name,
      m.doc,
      m.otlp_unit,
      Enum.map(points, &number/1),
      temporality,
      m.monotonic
    )
  end

  defp wrap(%Metric{kind: :histogram} = m, [%{value: {:exponential, _}} | _] = points, temp) do
    Proto.metric_exp_histogram(
      m.otlp_name,
      m.doc,
      m.otlp_unit,
      Enum.map(points, &exp_histogram/1),
      temp
    )
  end

  defp wrap(%Metric{kind: :histogram} = m, points, temporality) do
    Proto.metric_histogram(
      m.otlp_name,
      m.doc,
      m.otlp_unit,
      Enum.map(points, &histogram/1),
      temporality
    )
  end

  defp number(%{value: {:int, value}, series: s, start: start, time: time}),
    do: Proto.number_point_int(s.attrs, start, time, value)

  defp number(%{value: {:double, value}, series: s, start: start, time: time}),
    do: Proto.number_point_double(s.attrs, start, time, value)

  defp histogram(%{value: {:histogram, h}, series: s, start: start, time: time}),
    do: Proto.histogram_point(s.attrs, start, time, h.read, h.bounds, h.counts)

  defp exp_histogram(%{value: {:exponential, h}, series: s, start: start, time: time}),
    do: Proto.exp_histogram_point(s.attrs, start, time, h.read, h.scale, h.offset, h.counts)
end
