defmodule Caliper.Avro.Encode do
  @moduledoc false
  # Avro binary encoding for `Caliper.Avro.Schema`.
  #
  # Hand-written for the same reason the OTLP encoder is: Avro's binary
  # encoding is small enough that a dependency costs more than it saves.
  # Primitives are zigzag varints, strings and bytes are a length followed by
  # the bytes, arrays and maps are counted blocks, and a union is a branch
  # index followed by the branch. That is the whole format.
  #
  # The snapshot traversal and all delta arithmetic live in `Caliper.Point`.

  import Bitwise

  alias Caliper.Avro.Schema
  alias Caliper.Metric
  alias Caliper.Naming
  alias Caliper.Point
  alias Caliper.Snapshot

  @kinds %{sum: 0, gauge: 1, histogram: 2, exponential: 3}
  @temporalities %{cumulative: 0, delta: 1}

  @doc """
  Encodes a snapshot as one Avro datum per data point.

  Per-point rather than one blob so the push loop can split a batch across
  messages on the same boundaries it uses for OTLP.
  """
  @spec encode(Snapshot.t(), map()) :: {[iodata()], map()}
  def encode(%Snapshot{} = snapshot, state) do
    # Encoded once per export rather than once per point: the resource is the
    # same for every row, and it is the one part of an Avro row that is
    # repeated where OTLP would share it.
    resource = map_block(Map.to_list(snapshot.resource))
    temporality = Map.fetch!(@temporalities, state.temporality)
    {grouped, prev} = Point.take(snapshot, state)

    datums =
      Enum.flat_map(grouped, fn {metric, points} ->
        Enum.map(points, &record(metric, &1, resource, temporality))
      end)

    {datums, prev}
  end

  defp record(%Metric{} = m, point, resource, temporality) do
    [
      string(m.otlp_name),
      string(m.doc || ""),
      string(m.otlp_unit || ""),
      int(kind(point)),
      int(temporality),
      boolean(m.monotonic == true and point.kind != :gauge),
      long(point.start),
      long(point.time),
      resource,
      map_block(point.labels),
      value(point.value)
    ]
  end

  defp kind(%{kind: :gauge}), do: Map.fetch!(@kinds, :gauge)
  defp kind(%{value: {:exponential, _}}), do: Map.fetch!(@kinds, :exponential)
  defp kind(%{kind: :histogram}), do: Map.fetch!(@kinds, :histogram)
  defp kind(_point), do: Map.fetch!(@kinds, :sum)

  # A union's branch index is a *long*, so it is zigzag-encoded like any
  # other. Writing it as a bare varint makes branch 1 decode as -1, which is
  # the kind of bug only a reader finds.
  defp value({:int, v}), do: [long(Schema.union_index(:long)), long(v)]
  defp value({:double, v}), do: [long(Schema.union_index(:double)), double(v)]

  defp value({:histogram, h}) do
    [
      long(Schema.union_index(:histogram)),
      long(h.count),
      double(h.sum),
      optional_double(h.min),
      optional_double(h.max),
      array(h.bounds, &double/1),
      array(h.counts, &long/1)
    ]
  end

  defp value({:exponential, h}) do
    [
      long(Schema.union_index(:exp_histogram)),
      long(h.count),
      double(h.sum),
      optional_double(h.min),
      optional_double(h.max),
      int(h.scale),
      long(h.zero_count),
      int(h.offset),
      array(h.counts, &long/1)
    ]
  end

  # ---------------------------------------------------------------------------
  # Framing
  # ---------------------------------------------------------------------------

  @doc """
  Frames encoded datums into one message.

  Avro datum bytes are not self-describing, so a reader needs the schema from
  somewhere. All three ways to supply it are here because which is right
  depends entirely on the consumer:

    * `:ocf` — Object Container File. Carries the schema in a header, so a
      message stands alone and any Avro reader opens it with nothing
      configured. Costs roughly 1.5 KB of header per message.
    * `:confluent` — a zero byte, a four-byte big-endian schema id, then the
      datums. Five bytes, but needs a Schema Registry holding that id.
    * `:raw` — datums only, schema entirely out of band.

  Concatenating datums is legal precisely because every Avro type is
  self-delimiting.
  """
  @spec frame([iodata()], :raw | :confluent | :ocf, keyword()) :: iodata()
  def frame(datums, framing, opts \\ [])

  def frame(datums, :raw, _opts), do: datums

  def frame(datums, :confluent, opts) do
    id = Keyword.get(opts, :schema_id, 0)
    [<<0, id::big-32>>, datums]
  end

  def frame(datums, :ocf, opts) do
    sync = Keyword.get_lazy(opts, :sync_marker, fn -> :crypto.strong_rand_bytes(16) end)
    body = IO.iodata_to_binary(datums)

    header = [
      "Obj",
      <<1>>,
      # The metadata map: one block of two entries, then a zero-length block
      # closing it.
      long(2),
      string("avro.schema"),
      bytes(Schema.json()),
      string("avro.codec"),
      bytes("null"),
      long(0),
      sync
    ]

    [header, long(length(datums)), long(byte_size(body)), body, sync]
  end

  # ---------------------------------------------------------------------------
  # Primitives
  # ---------------------------------------------------------------------------

  # Avro encodes int and long as zigzag varints: the sign bit moves to the
  # bottom so small negatives stay one byte, which matters because an
  # exponential histogram's offset is routinely negative.
  defp int(value), do: varint(zigzag(value))
  defp long(value), do: varint(zigzag(value))

  defp zigzag(value) when value >= 0, do: value * 2
  defp zigzag(value), do: -value * 2 - 1

  defp varint(value) when value < 0x80, do: <<value>>
  defp varint(value), do: [<<0x80 ||| (value &&& 0x7F)>>, varint(value >>> 7)]

  defp double(value) when is_float(value), do: <<value::little-float-64>>
  defp double(value), do: <<value * 1.0::little-float-64>>

  defp boolean(true), do: <<1>>
  defp boolean(false), do: <<0>>

  defp string(value) when is_binary(value), do: [long(byte_size(value)), value]

  # `Naming.to_str/1` rather than `to_string/1`: it is total, where
  # `to_string/1` raises on a tuple or map.
  defp string(value), do: string(Naming.to_str(value))

  defp bytes(value), do: [long(byte_size(value)), value]

  # `["null", "double"]`, so the branch index is a long here too.
  defp optional_double(nil), do: long(0)
  defp optional_double(value), do: [long(1), double(value)]

  # An array or map is one or more blocks, each a count then the items, ended
  # by a zero count. One block is enough; the format allows more so a writer
  # can stream.
  defp array([], _encode), do: long(0)
  defp array(values, encode), do: [long(length(values)), Enum.map(values, encode), long(0)]

  defp map_block(pairs) when is_map(pairs), do: pairs |> Map.to_list() |> map_block()

  defp map_block([]), do: long(0)

  defp map_block(pairs) do
    [
      long(length(pairs)),
      Enum.map(pairs, fn {k, v} -> [string(k), string(v)] end),
      long(0)
    ]
  end
end
