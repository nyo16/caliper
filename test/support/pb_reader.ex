defmodule Caliper.Test.PBReader do
  @moduledoc """
  A minimal, independent protobuf wire reader used to verify the hand-written
  encoder.

  It knows nothing about `Caliper.OTLP.Proto` — it walks tags and wire types
  from first principles — so a bug shared between encoder and reader would have
  to be a bug in the protobuf wire format itself.
  """

  import Bitwise

  @type field ::
          {pos_integer(),
           {:varint, integer()} | {:fixed64, binary()} | {:bytes, binary()} | {:fixed32, binary()}}

  @doc "Splits a message into `{field_number, value}` pairs, in wire order."
  @spec fields(binary()) :: [field()]
  def fields(binary), do: fields(binary, [])

  defp fields(<<>>, acc), do: Enum.reverse(acc)

  defp fields(bin, acc) do
    {key, rest} = varint(bin)
    number = bsr(key, 3)

    case band(key, 7) do
      0 ->
        {value, rest} = varint(rest)
        fields(rest, [{number, {:varint, value}} | acc])

      1 ->
        <<value::binary-size(8), rest::binary>> = rest
        fields(rest, [{number, {:fixed64, value}} | acc])

      2 ->
        {len, rest} = varint(rest)
        <<value::binary-size(^len), rest::binary>> = rest
        fields(rest, [{number, {:bytes, value}} | acc])

      5 ->
        <<value::binary-size(4), rest::binary>> = rest
        fields(rest, [{number, {:fixed32, value}} | acc])
    end
  end

  defp varint(bin), do: varint(bin, 0, 0)
  defp varint(<<0::1, n::7, rest::binary>>, acc, shift), do: {acc ||| bsl(n, shift), rest}

  defp varint(<<1::1, n::7, rest::binary>>, acc, shift),
    do: varint(rest, acc ||| bsl(n, shift), shift + 7)

  defp zigzag(n), do: if(band(n, 1) == 1, do: -bsr(n + 1, 1), else: bsr(n, 1))

  defp u64(<<n::little-unsigned-64>>), do: n
  defp s64(<<n::little-signed-64>>), do: n
  defp f64(<<f::little-float-64>>), do: f

  @doc "Decodes a `KeyValue` whose value is an `AnyValue.string_value`."
  @spec string_kv(binary()) :: {binary(), binary()}
  def string_kv(binary) do
    fields = fields(binary)
    {_, {:bytes, key}} = List.keyfind(fields, 1, 0)
    {_, {:bytes, any}} = List.keyfind(fields, 2, 0)
    {_, {:bytes, value}} = List.keyfind(fields(any), 1, 0, {1, {:bytes, ""}})
    {key, value}
  end

  @doc """
  Decodes a `Metric`, including whichever `data` oneof it carries.

  Returns `%{name, description, unit, data, temporality, monotonic, points}`.
  """
  @spec metric(binary()) :: map()
  def metric(binary) do
    binary
    |> fields()
    |> Enum.reduce(
      %{
        name: "",
        description: "",
        unit: "",
        data: nil,
        temporality: nil,
        monotonic: false,
        points: []
      },
      fn
        {1, {:bytes, v}}, acc -> %{acc | name: v}
        {2, {:bytes, v}}, acc -> %{acc | description: v}
        {3, {:bytes, v}}, acc -> %{acc | unit: v}
        {5, {:bytes, v}}, acc -> Map.merge(acc, gauge(v))
        {7, {:bytes, v}}, acc -> Map.merge(acc, sum(v))
        {9, {:bytes, v}}, acc -> Map.merge(acc, histogram(v))
        {10, {:bytes, v}}, acc -> Map.merge(acc, exp_histogram(v))
        _, acc -> acc
      end
    )
  end

  defp gauge(binary) do
    %{data: :gauge, points: for({1, {:bytes, p}} <- fields(binary), do: number_point(p))}
  end

  defp sum(binary) do
    fs = fields(binary)

    %{
      data: :sum,
      points: for({1, {:bytes, p}} <- fs, do: number_point(p)),
      temporality: unwrap_varint(List.keyfind(fs, 2, 0)),
      monotonic: unwrap_varint(List.keyfind(fs, 3, 0)) == 1
    }
  end

  defp histogram(binary) do
    fs = fields(binary)

    %{
      data: :histogram,
      points: for({1, {:bytes, p}} <- fs, do: histogram_point(p)),
      temporality: unwrap_varint(List.keyfind(fs, 2, 0))
    }
  end

  defp exp_histogram(binary) do
    fs = fields(binary)

    %{
      data: :exponential_histogram,
      points: for({1, {:bytes, p}} <- fs, do: exp_point(p)),
      temporality: unwrap_varint(List.keyfind(fs, 2, 0))
    }
  end

  defp unwrap_varint({_, {:varint, v}}), do: v
  defp unwrap_varint(nil), do: nil

  defp number_point(binary) do
    Enum.reduce(fields(binary), %{attributes: [], start: 0, time: 0, value: nil}, fn
      {2, {:fixed64, v}}, acc -> %{acc | start: u64(v)}
      {3, {:fixed64, v}}, acc -> %{acc | time: u64(v)}
      {4, {:fixed64, v}}, acc -> %{acc | value: f64(v)}
      {6, {:fixed64, v}}, acc -> %{acc | value: s64(v)}
      {7, {:bytes, v}}, acc -> %{acc | attributes: acc.attributes ++ [string_kv(v)]}
      _, acc -> acc
    end)
  end

  defp histogram_point(binary) do
    Enum.reduce(
      fields(binary),
      %{
        attributes: [],
        start: 0,
        time: 0,
        count: 0,
        sum: 0.0,
        bucket_counts: [],
        explicit_bounds: []
      },
      fn
        {2, {:fixed64, v}}, acc -> %{acc | start: u64(v)}
        {3, {:fixed64, v}}, acc -> %{acc | time: u64(v)}
        {4, {:fixed64, v}}, acc -> %{acc | count: u64(v)}
        {5, {:fixed64, v}}, acc -> %{acc | sum: f64(v)}
        {6, {:bytes, v}}, acc -> %{acc | bucket_counts: packed_fixed64(v)}
        {7, {:bytes, v}}, acc -> %{acc | explicit_bounds: packed_double(v)}
        {9, {:bytes, v}}, acc -> %{acc | attributes: acc.attributes ++ [string_kv(v)]}
        _, acc -> acc
      end
    )
  end

  defp exp_point(binary) do
    Enum.reduce(
      fields(binary),
      %{
        attributes: [],
        start: 0,
        time: 0,
        count: 0,
        sum: 0.0,
        scale: 0,
        zero_count: 0,
        offset: 0,
        bucket_counts: [],
        min: nil,
        max: nil
      },
      fn
        {1, {:bytes, v}}, acc -> %{acc | attributes: acc.attributes ++ [string_kv(v)]}
        {2, {:fixed64, v}}, acc -> %{acc | start: u64(v)}
        {3, {:fixed64, v}}, acc -> %{acc | time: u64(v)}
        {4, {:fixed64, v}}, acc -> %{acc | count: u64(v)}
        {5, {:fixed64, v}}, acc -> %{acc | sum: f64(v)}
        {6, {:varint, v}}, acc -> %{acc | scale: zigzag(v)}
        {7, {:fixed64, v}}, acc -> %{acc | zero_count: u64(v)}
        {8, {:bytes, v}}, acc -> Map.merge(acc, buckets(v))
        {12, {:fixed64, v}}, acc -> %{acc | min: f64(v)}
        {13, {:fixed64, v}}, acc -> %{acc | max: f64(v)}
        _, acc -> acc
      end
    )
  end

  defp buckets(binary) do
    Enum.reduce(fields(binary), %{offset: 0, bucket_counts: []}, fn
      {1, {:varint, v}}, acc -> %{acc | offset: zigzag(v)}
      {2, {:bytes, v}}, acc -> %{acc | bucket_counts: packed_varint(v)}
      _, acc -> acc
    end)
  end

  defp packed_varint(<<>>), do: []

  defp packed_varint(bin) do
    {n, rest} = varint(bin)
    [n | packed_varint(rest)]
  end

  defp packed_fixed64(<<>>), do: []
  defp packed_fixed64(<<n::little-unsigned-64, rest::binary>>), do: [n | packed_fixed64(rest)]

  defp packed_double(<<>>), do: []
  defp packed_double(<<f::little-float-64, rest::binary>>), do: [f | packed_double(rest)]
end
