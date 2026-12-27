defmodule Caliper.Test.RowBinaryReader do
  @moduledoc """
  A minimal, independent `RowBinaryWithNamesAndTypes` reader.

  Written against ClickHouse's format documentation rather than against
  `Caliper.ClickHouse.RowBinary`, for the same reason `Caliper.Test.PBReader`
  exists: an encoder checked by its own helpers only proves it is
  self-consistent. This decodes by the spec's rules — LEB128 lengths,
  little-endian fixed widths, interleaved map entries — so a test that round
  trips through it has shown the bytes mean what the server will read.

  It parses the declared type strings from the header, which is also how it
  catches a column order that drifted: the types say what to read next, and
  reading a `Float64` where the table declares a `String` runs off the end.
  """

  import Bitwise

  @doc """
  Decodes a whole payload into `{columns, rows}`.

  `columns` is `[{name, type}]` from the header; each row is a list of
  decoded values in the same order.
  """
  @spec decode(binary()) :: {[{binary(), binary()}], [[term()]]}
  def decode(payload) do
    {count, rest} = varint(payload)
    {names, rest} = take(rest, count, &string/1)
    {types, rest} = take(rest, count, &string/1)

    columns = Enum.zip(names, types)
    {columns, rows(rest, types, [])}
  end

  @doc "Decodes and zips each row into a map keyed by column name."
  @spec decode_maps(binary()) :: [%{binary() => term()}]
  def decode_maps(payload) do
    {columns, rows} = decode(payload)
    names = Enum.map(columns, &elem(&1, 0))
    Enum.map(rows, fn row -> names |> Enum.zip(row) |> Map.new() end)
  end

  defp rows(<<>>, _types, acc), do: Enum.reverse(acc)

  defp rows(bin, types, acc) do
    {row, rest} = take(bin, length(types), types)
    rows(rest, types, [row | acc])
  end

  # Reads `n` values, either all with one reader or one reader per position.
  defp take(bin, n, fun) when is_function(fun, 1) do
    Enum.map_reduce(1..n//1, bin, fn _, rest -> fun.(rest) end)
  end

  defp take(bin, _n, types) when is_list(types) do
    Enum.map_reduce(types, bin, fn type, rest -> value(type, rest) end)
  end

  # --- values ----------------------------------------------------------------

  # `LowCardinality(T)` is wire-identical to `T` in RowBinary. Stripping the
  # wrapper here is the reader's whole acknowledgement of it.
  defp value("LowCardinality(" <> rest, bin), do: value(unwrap(rest), bin)

  defp value("String", bin), do: string(bin)
  defp value("UInt32", <<v::little-unsigned-32, rest::binary>>), do: {v, rest}
  defp value("Int32", <<v::little-signed-32, rest::binary>>), do: {v, rest}
  defp value("UInt64", <<v::little-unsigned-64, rest::binary>>), do: {v, rest}
  defp value("Float64", <<v::little-float-64, rest::binary>>), do: {v, rest}
  defp value("Bool", <<v, rest::binary>>), do: {v == 1, rest}
  defp value("DateTime", <<v::little-unsigned-32, rest::binary>>), do: {v, rest}

  defp value("Array(" <> rest, bin) do
    inner = unwrap(rest)
    {n, bin} = varint(bin)
    take(bin, n, fn b -> value(inner, b) end)
  end

  defp value("Map(" <> rest, bin) do
    [k, v] = split_two(unwrap(rest))
    {n, bin} = varint(bin)

    {pairs, rest} =
      take(bin, n, fn b ->
        {key, b} = value(k, b)
        {val, b} = value(v, b)
        {{key, val}, b}
      end)

    {Map.new(pairs), rest}
  end

  # --- primitives ------------------------------------------------------------

  defp string(bin) do
    {len, body} = varint(bin)
    <<s::binary-size(^len), rest::binary>> = body
    {s, rest}
  end

  defp varint(bin), do: varint(bin, 0, 0)

  defp varint(<<1::1, chunk::7, rest::binary>>, shift, acc),
    do: varint(rest, shift + 7, acc ||| chunk <<< shift)

  defp varint(<<0::1, chunk::7, rest::binary>>, shift, acc),
    do: {acc ||| chunk <<< shift, rest}

  # Drops the trailing `)` of a parameterised type.
  defp unwrap(rest), do: binary_part(rest, 0, byte_size(rest) - 1)

  # Splits `K, V` at the comma that is not inside a nested parameter list, so
  # `Map(LowCardinality(String), String)` yields the two parameters and not
  # the comma inside `LowCardinality(...)`.
  defp split_two(inner) do
    {left, right, _} =
      inner
      |> String.graphemes()
      |> Enum.reduce({"", nil, 0}, fn
        "(", {l, nil, d} -> {l <> "(", nil, d + 1}
        ")", {l, nil, d} -> {l <> ")", nil, d - 1}
        ",", {l, nil, 0} -> {l, "", 0}
        c, {l, nil, d} -> {l <> c, nil, d}
        c, {l, r, d} -> {l, r <> c, d}
      end)

    [String.trim(left), String.trim(right)]
  end
end
