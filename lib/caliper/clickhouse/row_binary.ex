defmodule Caliper.ClickHouse.RowBinary do
  @moduledoc false
  # ClickHouse's `RowBinary` wire format, as iodata.
  #
  # Row-oriented and positional: a row is its columns' encodings concatenated,
  # with no delimiters and no per-row framing. That is what lets a row be
  # built in one pass straight out of a snapshot, with a metric name that is
  # already a binary going onto the wire without a copy.
  #
  # The one thing worth knowing before reading this: `LowCardinality(T)` is
  # wire-identical to `T` here. The dictionary encoding belongs to the
  # `Native` format, so the OTel schema's heavy use of
  # `Map(LowCardinality(String), String)` costs this module nothing — it is a
  # plain `Map(String, String)` on the wire. The declared type still has to
  # appear verbatim in the header (see `Caliper.ClickHouse.Schema`), because
  # that is what the server compares against the table.
  #
  # https://clickhouse.com/docs/interfaces/formats/RowBinary

  import Bitwise

  @doc """
  Unsigned LEB128, which ClickHouse calls `VarUInt`.

  Every variable length in the format is one of these: a string's byte
  length, an array's element count, a map's entry count, the header's column
  count. Metric names, attribute keys and bucket arrays are almost always
  shorter than 128 bytes, so the single-byte case is worth its own clause.
  """
  @spec varint(non_neg_integer()) :: iodata()
  def varint(n) when n < 128, do: <<n>>
  def varint(n), do: <<1::1, n &&& 0x7F::7, IO.iodata_to_binary(varint(n >>> 7))::binary>>

  @doc "`String`: byte length, then the bytes. Not required to be valid UTF-8."
  @spec string(binary()) :: iodata()
  def string(""), do: <<0>>
  def string(s) when is_binary(s), do: [varint(byte_size(s)), s]

  @spec u32(non_neg_integer()) :: iodata()
  def u32(n), do: <<n::little-unsigned-32>>

  @spec i32(integer()) :: iodata()
  def i32(n), do: <<n::little-signed-32>>

  @spec u64(non_neg_integer()) :: iodata()
  def u64(n), do: <<n::little-unsigned-64>>

  @doc """
  `Float64`.

  `* 1.0` rather than a guard: a counter's value arrives as an integer
  whenever every observation was one, and Erlang's bit syntax will not widen
  an integer into a float field.
  """
  @spec f64(number()) :: iodata()
  def f64(n), do: <<n * 1.0::little-float-64>>

  @doc "`Boolean`, which is ClickHouse's alias for `UInt8`."
  @spec bool(boolean()) :: iodata()
  def bool(true), do: <<1>>
  def bool(false), do: <<0>>

  @doc """
  `DateTime`: a `UInt32` of whole seconds since the Unix epoch.

  The OTel metrics tables store second resolution, not the `DateTime64(9)`
  the logs and traces tables use, so a nanosecond timestamp loses its
  sub-second part here rather than at the server. Truncating toward zero
  matches what ClickHouse does to a `DateTime64` cast down to `DateTime`,
  and both are below the resolution any export interval can distinguish.

  Clamped at zero: the column is unsigned, and a start time of 0 — which is
  what a gauge carries, having no window — would otherwise wrap.
  """
  @spec datetime(integer()) :: iodata()
  def datetime(nanos) when nanos <= 0, do: <<0::little-unsigned-32>>
  def datetime(nanos), do: <<div(nanos, 1_000_000_000)::little-unsigned-32>>

  @doc """
  `Array(T)`: element count, then the elements back to back.

  No per-element length and no padding, so `Array(UInt64)` is the count
  followed by `8 × n` bytes.
  """
  @spec array([term()], (term() -> iodata())) :: iodata()
  def array([], _fun), do: <<0>>
  def array(list, fun), do: [varint(length(list)), Enum.map(list, fun)]

  @doc "An empty array of any element type: just the zero count."
  @spec empty_array() :: iodata()
  def empty_array, do: <<0>>

  @doc """
  `Map(K, V)`: entry count, then key and value **interleaved** per entry.

  Interleaved is the RowBinary rule and the opposite of `Native`, which
  stores all keys then all values. Keys need no sorting, so a map goes out in
  whatever order it is held in.
  """
  @spec map([{binary(), binary()}]) :: iodata()
  def map([]), do: <<0>>

  def map(pairs) when is_list(pairs) do
    [varint(length(pairs)), Enum.map(pairs, fn {k, v} -> [string(k), string(v)] end)]
  end

  @doc """
  The `RowBinaryWithNamesAndTypes` header: column count, the names, the types.

  Sent once per request, before any row. With
  `input_format_with_names_use_header` and
  `input_format_with_types_use_header` — both on by default — the server maps
  columns by *name* and checks each declared type against the table before it
  parses a single row.

  That check is the reason this format is used rather than bare `RowBinary`.
  A positional encoder against a table someone else owns is one
  `ALTER TABLE ... ADD COLUMN` away from writing `Float64` bytes into a
  `String` column: both are eight bytes, the insert succeeds, and the damage
  is silent. With the header the server rejects the request by name instead.
  """
  @spec header([binary()], [binary()]) :: iodata()
  def header(names, types) when length(names) == length(types) do
    [
      varint(length(names)),
      Enum.map(names, &string/1),
      Enum.map(types, &string/1)
    ]
  end
end
