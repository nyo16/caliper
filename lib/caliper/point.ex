defmodule Caliper.Point do
  @moduledoc false
  # One traversal of a snapshot, shared by every encoding.
  #
  # Storage is always cumulative, so a `:delta` sink has to subtract the
  # previous export — and that subtraction is the one piece of sink logic
  # that is genuinely easy to get wrong. It is written once here rather than
  # once per wire format, because three copies of it would eventually be
  # three slightly different copies, and the symptom of a wrong one is
  # silently missing counts rather than a crash.
  #
  # Returns `{points, prev}`. `prev` is the checkpoint the caller commits
  # *only* once the payload has been accepted; see `Caliper.Sink.Push`.

  alias Caliper.Histogram
  alias Caliper.Metric
  alias Caliper.Naming
  alias Caliper.Snapshot

  @type value ::
          {:int, integer()}
          | {:double, float()}
          | {:histogram, map()}
          | {:exponential, map()}

  @type t :: %{
          metric: Metric.t(),
          kind: :sum | :gauge | :histogram,
          series: map(),
          start: non_neg_integer(),
          time: non_neg_integer(),
          value: value()
        }

  @spec take(Snapshot.t(), map()) :: {[{Metric.t(), [t()]}], map()}
  def take(%Snapshot{} = snapshot, state) do
    now = snapshot.time_unix_nano
    globals = Enum.map(snapshot.global_tags, fn {k, v} -> {k, Naming.to_str(v)} end)

    start =
      case state.temporality do
        :delta -> state.window_start
        :cumulative -> snapshot.start_time_unix_nano
      end

    {grouped, prev} =
      snapshot
      |> Snapshot.by_metric()
      |> Enum.map_reduce(%{}, fn {metric, series}, prev ->
        {points, prev} =
          Enum.flat_map_reduce(series, prev, fn s, prev ->
            point(metric, s, globals, start, now, state, prev)
          end)

        {{metric, points}, prev}
      end)

    {Enum.reject(grouped, fn {_metric, points} -> points == [] end), prev}
  end

  # --- gauges ----------------------------------------------------------------

  # A gauge is a reading, not an accumulation: there is nothing to subtract,
  # and its start time is meaningless, so it is zero rather than the window.
  defp point(%Metric{kind: :gauge} = m, s, globals, _start, now, _state, prev) do
    {:scalar, value} = s.point
    {[build(m, :gauge, s, globals, 0, now, scalar(value * m.scale))], prev}
  end

  # --- counters and sums -----------------------------------------------------

  defp point(%Metric{} = m, %{point: {:scalar, value}} = s, globals, start, now, state, prev) do
    key = {m.id, s.tags}
    value = value * m.scale

    case state.temporality do
      :cumulative ->
        {[build(m, :sum, s, globals, start, now, scalar(value))], Map.put(prev, key, value)}

      :delta ->
        delta = value - Map.get(state.prev, key, 0)
        prev = Map.put(prev, key, value)

        # A series that did not move contributes nothing to a delta window.
        # The `has_key?` guard is what lets a genuine first observation of
        # zero through, which a bare `delta == 0` would swallow forever.
        if delta == 0 and Map.has_key?(state.prev, key) do
          {[], prev}
        else
          {[build(m, :sum, s, globals, start, now, scalar(delta))], prev}
        end
    end
  end

  # --- histograms ------------------------------------------------------------

  defp point(
         %Metric{kind: :histogram} = m,
         %{point: {:histogram, read}} = s,
         globals,
         start,
         now,
         st,
         prev
       ) do
    key = {m.id, s.tags}
    current = scaled(read, m.scale)

    {emitted, stored} =
      case st.temporality do
        :cumulative -> {current, current}
        :delta -> {subtract(current, Map.get(st.prev, key)), current}
      end

    prev = Map.put(prev, key, stored)

    if emitted.count == 0 do
      {[], prev}
    else
      {[build(m, :histogram, s, globals, start, now, histogram(m, emitted, st.histograms))], prev}
    end
  end

  # `labels` is zipped here rather than in each encoder because neither of the
  # obvious fields is what it looks like: `series.tags` is a values-only tuple
  # used to deduplicate series, and `series.attrs` is already-encoded protobuf
  # bytes for the OTLP path. The keys live on the metric.
  #
  # The globals go first, matching the order `Registrar.render_labels/3` and
  # `Registrar.otlp_attrs/3` already use, so every encoding agrees on a
  # series' identity. Leaving them out here silently dropped them from the
  # JSON and Avro encodings while Prometheus and OTLP protobuf kept them.
  #
  # `Naming.to_str/1` rather than `to_string/1`: it is total, where
  # `to_string/1` raises on a tuple or map and renders a charlist as text.
  # A raise here would reach `Caliper.Sink.Push.export/1`, which has no
  # rescue, and losing the sink loses the delta checkpoint with it.
  defp build(metric, kind, series, globals, start, time, value) do
    pairs =
      metric.tags
      |> Enum.zip(Tuple.to_list(series.tags))
      |> Enum.map(fn {k, v} -> {k, Naming.to_str(v)} end)

    %{
      metric: metric,
      kind: kind,
      series: series,
      labels: globals ++ pairs,
      start: start,
      time: time,
      value: value
    }
  end

  defp scalar(value) when is_integer(value), do: {:int, value}
  defp scalar(value), do: {:double, value}

  # The dense `:atomics` array already *is* the exponential representation, so
  # `:exponential` is a read rather than a conversion. `:explicit` collapses
  # it onto the same `le` ladder the Prometheus sink uses, which is what makes
  # the two sinks agree about one distribution's shape.
  defp histogram(%Metric{hist: %Histogram.Exponential{}}, read, :exponential) do
    {scale, offset, counts} = Histogram.otlp_buckets(read)

    {:exponential,
     %{
       count: read.count,
       sum: read.sum,
       min: read.min,
       max: read.max,
       scale: scale,
       offset: offset,
       # Negative observations fold into the zero bucket. OTLP has negative
       # buckets, this storage does not — the index has no room below zero —
       # so there is nowhere else for them that keeps
       # `sum(counts) + zero_count == count`, which the data model requires
       # and consumers rely on. `le_buckets/2` already folds them into its
       # base line for the same reason.
       zero_count: read.zero_count + read.negative_count,
       counts: counts,
       read: read
     }}
  end

  defp histogram(%Metric{} = m, read, _mode) do
    {bounds, counts} = explicit_view(read, m)

    {:histogram,
     %{
       count: read.count,
       sum: read.sum,
       min: read.min,
       max: read.max,
       bounds: bounds,
       counts: counts,
       read: read
     }}
  end

  defp explicit_view(read, %Metric{}) do
    cumulative = Histogram.le_buckets(read, 1)

    {bounds, counts, _} =
      Enum.reduce(cumulative, {[], [], 0}, fn
        {:infinity, total}, {bounds, counts, running} ->
          {bounds, [total - running | counts], total}

        {bound, total}, {bounds, counts, running} ->
          {[bound | bounds], [total - running | counts], total}
      end)

    {Enum.reverse(bounds), Enum.reverse(counts)}
  end

  defp scaled(read, 1), do: read

  defp scaled(read, scale) do
    %{
      read
      | sum: read.sum * scale,
        min: read.min && read.min * scale,
        max: read.max && read.max * scale
    }
  end

  defp subtract(current, nil), do: current

  # Every field here is recovered by subtracting the previous export — except
  # `min` and `max`, which cannot be. Storage keeps a lifetime extreme, and
  # there is no arithmetic that turns two lifetime minima into the minimum of
  # the interval between them: a 2ms request at t=0 leaves `min: 2` forever,
  # so every later delta point would claim an interval minimum it never saw.
  # The data model makes both optional precisely because a cumulative store
  # cannot always supply them, so a delta point omits them rather than
  # reporting a figure that is wrong in a direction the consumer cannot
  # detect. `count`, `sum` and the buckets still describe the interval
  # exactly, and a quantile read off the buckets is unaffected.
  defp subtract(current, previous) do
    %{
      current
      | count: current.count - previous.count,
        sum: current.sum - previous.sum,
        zero_count: current.zero_count - previous.zero_count,
        negative_count: current.negative_count - previous.negative_count,
        underflow: current.underflow - previous.underflow,
        overflow: current.overflow - previous.overflow,
        min: nil,
        max: nil,
        buckets: subtract_lists(current.buckets, previous.buckets)
    }
  end

  defp subtract_lists(a, b), do: Enum.zip_with(a, b, &-/2)
end
