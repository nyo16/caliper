defmodule Caliper.ClickHouse.Encode do
  @moduledoc false
  # Snapshot -> `RowBinary` rows, grouped by destination table.
  #
  # Runs over `Caliper.Point`, the same traversal the OTLP, JSON and Avro
  # encodings use, so the delta arithmetic and the checkpoint rule are shared
  # rather than reimplemented. What differs here is only the row layout.
  #
  # Returns `{[{kind, rows}], prev}` where `kind` names one of the four
  # metrics tables. `Caliper.Sink.Push` keeps each group's rows together,
  # because one `INSERT` addresses one table.

  alias Caliper.ClickHouse.RowBinary, as: RB
  alias Caliper.ClickHouse.Schema
  alias Caliper.Metric
  alias Caliper.Point

  # The OTLP enum, stored raw: 0 unspecified, 1 delta, 2 cumulative.
  @delta 1
  @cumulative 2

  @spec encode(Caliper.Snapshot.t(), map()) :: {[{Schema.kind(), [iodata()]}], map()}
  def encode(snapshot, state) do
    {grouped, prev} = Point.take(snapshot, state)

    resource = attributes(snapshot.resource)
    service = service_name(snapshot.resource)
    {scope_name, scope_version} = state.scope
    temporality = if state.temporality == :delta, do: @delta, else: @cumulative

    ctx = %{
      resource: resource,
      service: service,
      scope_name: scope_name,
      scope_version: scope_version,
      temporality: temporality
    }

    # One tagged item per row rather than one per table: `Caliper.Sink.Push`
    # groups by tag and splits *within* a tag, so a table whose rows exceed
    # the transport's message limit is still sent as several inserts. Pre-
    # grouping here would make the largest table unsplittable.
    rows =
      Enum.flat_map(grouped, fn {metric, points} ->
        Enum.map(points, fn point -> {kind(point), row(metric, point, ctx)} end)
      end)

    {rows, prev}
  end

  # Which table a point belongs in. A histogram's *storage* is always
  # exponential; `histograms: :explicit` is a view taken at export, and the
  # two land in different tables because they are different OTLP types.
  defp kind(%{kind: :gauge}), do: :gauge
  defp kind(%{kind: :sum}), do: :sum
  defp kind(%{value: {:exponential, _}}), do: :exponential_histogram
  defp kind(%{value: {:histogram, _}}), do: :histogram

  # --- rows ------------------------------------------------------------------

  defp row(%Metric{} = m, %{value: {:exponential, h}} = p, ctx) do
    [
      identity(m, p, ctx),
      RB.datetime(p.start),
      RB.datetime(p.time),
      RB.u64(h.count),
      RB.f64(h.sum),
      RB.i32(h.scale),
      RB.u64(h.zero_count),
      RB.i32(h.offset),
      RB.array(h.counts, &RB.u64/1),
      # Caliper records no negative observations: a duration cannot be
      # negative, and the storage index has no room below zero. The columns
      # exist in the schema, so they are written empty rather than omitted.
      RB.i32(0),
      RB.empty_array(),
      exemplars(),
      RB.u32(0),
      RB.f64(h.min || 0),
      RB.f64(h.max || 0),
      RB.i32(ctx.temporality)
    ]
  end

  defp row(%Metric{} = m, %{value: {:histogram, h}} = p, ctx) do
    [
      identity(m, p, ctx),
      RB.datetime(p.start),
      RB.datetime(p.time),
      RB.u64(h.count),
      RB.f64(h.sum),
      RB.array(h.counts, &RB.u64/1),
      RB.array(h.bounds, &RB.f64/1),
      exemplars(),
      RB.u32(0),
      RB.f64(h.min || 0),
      RB.f64(h.max || 0),
      RB.i32(ctx.temporality)
    ]
  end

  defp row(%Metric{} = m, %{kind: :sum} = p, ctx) do
    [
      identity(m, p, ctx),
      RB.datetime(p.start),
      RB.datetime(p.time),
      RB.f64(scalar(p.value)),
      RB.u32(0),
      exemplars(),
      RB.i32(ctx.temporality),
      RB.bool(m.monotonic)
    ]
  end

  defp row(%Metric{} = m, %{kind: :gauge} = p, ctx) do
    [
      identity(m, p, ctx),
      RB.datetime(p.start),
      RB.datetime(p.time),
      RB.f64(scalar(p.value)),
      RB.u32(0),
      exemplars()
    ]
  end

  # The twelve columns every table starts with. `ResourceAttributes` is the
  # same list on every row of an export; it is built once per export and the
  # already-encoded iodata is shared by reference, not re-encoded per row.
  defp identity(%Metric{} = m, p, ctx) do
    [
      ctx.resource,
      RB.string(""),
      RB.string(ctx.scope_name),
      RB.string(ctx.scope_version),
      RB.map([]),
      RB.u32(0),
      RB.string(""),
      RB.string(ctx.service),
      RB.string(m.otlp_name),
      RB.string(m.doc || ""),
      RB.string(m.otlp_unit),
      RB.map(labels(p.labels))
    ]
  end

  # Five empty arrays, one per `Exemplars` component. They are `Nested`
  # columns, so a row's component arrays must all have the same length —
  # empty everywhere is consistent by construction.
  defp exemplars, do: [<<0>>, <<0>>, <<0>>, <<0>>, <<0>>]

  defp scalar({:int, v}), do: v
  defp scalar({:double, v}), do: v

  defp labels(pairs), do: Enum.map(pairs, fn {k, v} -> {to_string(k), v} end)

  # Resource values are already strings by the time a snapshot carries them,
  # but a resource is user-supplied and `Map.new/2` over it is cheap, so this
  # stays total rather than trusting that.
  defp attributes(resource) do
    resource
    |> Enum.map(fn {k, v} -> {to_string(k), Caliper.Naming.to_str(v)} end)
    |> RB.map()
    |> IO.iodata_to_binary()
  end

  # `ServiceName` leads the table's `ORDER BY`, so it decides how much of a
  # part a query can skip. It is a copy of `service.name` out of the resource,
  # which is what the Collector's exporter does and what Grafana's metrics
  # browser groups by.
  defp service_name(resource) do
    Caliper.Naming.to_str(Map.get(resource, "service.name", ""))
  end
end
