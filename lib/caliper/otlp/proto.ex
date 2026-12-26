defmodule Caliper.OTLP.Proto do
  @moduledoc """
  A hand-written protobuf encoder for the OTLP metrics subset.

  ## Why not a generated encoder

  `opentelemetry_exporter` pulls in eight transitive packages — `grpcbox`,
  `chatterbox`, `hpax`, `acceptor_pool`, `gproc`, `ctx`, … — an entire HTTP/2
  server stack, to make one unary RPC that we do not need, because every
  collector and vendor accepts OTLP over HTTP on port 4318 and the Erlang SDK
  itself defaults to that transport.

  `:protobuf`'s reflective encoder is a single dependency, but it insists on
  materializing the whole message graph as structs first: a 500-point export
  means ~4,500 struct allocations whose only purpose is to be walked once, with
  a map lookup and a `try` frame per field. A measured comparison of the same
  payload put a hand-written iodata encoder 4.7–4.9x ahead.

  The deciding factor is that a hand-written encoder can emit **straight from
  storage**: a series' attribute block is immutable, so it is encoded once at
  series creation and spliced in as a binary on every export forever after.
  That is not expressible through generated structs.

  The surface is small and frozen: `metrics.proto` reserves the removed field
  numbers and has only ever added fields since v0.9.

  Field numbers and wire types are from
  https://github.com/open-telemetry/opentelemetry-proto/blob/main/opentelemetry/proto/metrics/v1/metrics.proto
  """

  import Bitwise

  # Wire tags: (field_number <<< 3) ||| wire_type.
  # 0 varint · 1 fixed64 · 2 length-delimited · 5 fixed32
  @req_resource_metrics 0x0A

  @rm_resource 0x0A
  @rm_scope_metrics 0x12

  @res_attributes 0x0A

  @sm_scope 0x0A
  @sm_metrics 0x12

  @scope_name 0x0A
  @scope_version 0x12

  @metric_name 0x0A
  @metric_description 0x12
  @metric_unit 0x1A
  @metric_gauge 0x2A
  @metric_sum 0x3A
  @metric_histogram 0x4A
  @metric_exp_histogram 0x52

  @sum_data_points 0x0A
  @sum_temporality 0x10
  @sum_is_monotonic 0x18

  @gauge_data_points 0x0A

  @hist_data_points 0x0A
  @hist_temporality 0x10

  @ndp_start 0x11
  @ndp_time 0x19
  @ndp_as_double 0x21
  @ndp_as_int 0x31
  @ndp_attributes 0x3A

  @hdp_start 0x11
  @hdp_time 0x19
  @hdp_count 0x21
  @hdp_sum 0x29
  @hdp_bucket_counts 0x32
  @hdp_explicit_bounds 0x3A
  @hdp_attributes 0x4A
  @hdp_min 0x59
  @hdp_max 0x61

  @ehdp_attributes 0x0A
  @ehdp_start 0x11
  @ehdp_time 0x19
  @ehdp_count 0x21
  @ehdp_sum 0x29
  @ehdp_scale 0x30
  @ehdp_zero_count 0x39
  @ehdp_positive 0x42
  @ehdp_min 0x61
  @ehdp_max 0x69

  @buckets_offset 0x08
  @buckets_counts 0x12

  @kv_key 0x0A
  @kv_value 0x12
  @any_string 0x0A

  @delta 1
  @cumulative 2

  @doc "Aggregation temporality enum values."
  def temporality(:delta), do: @delta
  def temporality(:cumulative), do: @cumulative

  # ---------------------------------------------------------------------------
  # Primitives
  # ---------------------------------------------------------------------------

  @doc "Base-128 varint."
  @spec varint(non_neg_integer()) :: iodata()
  def varint(n) when n < 128, do: <<n>>
  def varint(n), do: [<<1::1, band(n, 0x7F)::7>>, varint(bsr(n, 7))]

  @doc "Zigzag-encoded signed varint, for `sint32`/`sint64` fields."
  @spec zigzag(integer()) :: iodata()
  def zigzag(n) when n < 0, do: varint(-2 * n - 1)
  def zigzag(n), do: varint(2 * n)

  @doc "Length-delimited submessage."
  @spec embed(byte(), iodata()) :: iodata()
  def embed(tag, body), do: [tag, varint(IO.iodata_length(body)), body]

  @doc "Length-delimited string. Omitted when empty, per proto3 implicit presence."
  @spec string(byte(), binary()) :: iodata()
  def string(_tag, ""), do: []
  def string(tag, value), do: [tag, varint(byte_size(value)), value]

  defp fixed64(tag, n), do: [tag, <<n::little-unsigned-64>>]
  defp sfixed64(tag, n), do: [tag, <<n::little-signed-64>>]
  defp double(tag, f), do: [tag, <<f * 1.0::little-float-64>>]
  defp varint_field(_tag, 0), do: []
  defp varint_field(tag, n), do: [tag, varint(n)]

  # ---------------------------------------------------------------------------
  # Attributes
  # ---------------------------------------------------------------------------

  @doc """
  Encodes a list of `{key, value}` string pairs as repeated `KeyValue`.

  Called once per series, at series creation. The resulting binary is stored
  next to the series and spliced verbatim into every export, which removes what
  is otherwise the dominant cost of an OTLP metrics payload.
  """
  @spec attributes([{binary(), binary()}]) :: binary()
  def attributes(pairs) do
    pairs
    |> Enum.map(fn {k, v} ->
      embed(@ndp_attributes, [string(@kv_key, k), embed(@kv_value, string(@any_string, v))])
    end)
    |> IO.iodata_to_binary()
  end

  # Attributes are field 7 on NumberDataPoint but 9 on HistogramDataPoint and 1
  # on ExponentialHistogramDataPoint. Rather than encode three copies, the
  # cached block is encoded with the NumberDataPoint tag and retagged in place:
  # all three tags are a single byte, so this is a byte substitution on a
  # binary we already own.
  @doc false
  @spec retag_attributes(binary(), byte()) :: iodata()
  def retag_attributes(<<>>, _tag), do: []
  def retag_attributes(bin, @ndp_attributes), do: bin

  def retag_attributes(bin, tag), do: do_retag(bin, tag, [])

  defp do_retag(<<>>, _tag, acc), do: Enum.reverse(acc)

  defp do_retag(<<@ndp_attributes, rest::binary>>, tag, acc) do
    {len, rest} = read_varint(rest, 0, 0)
    <<body::binary-size(^len), tail::binary>> = rest
    do_retag(tail, tag, [body, varint(len), tag | acc])
  end

  defp read_varint(<<0::1, n::7, rest::binary>>, acc, shift), do: {acc ||| bsl(n, shift), rest}

  defp read_varint(<<1::1, n::7, rest::binary>>, acc, shift),
    do: read_varint(rest, acc ||| bsl(n, shift), shift + 7)

  # ---------------------------------------------------------------------------
  # Data points
  # ---------------------------------------------------------------------------

  @doc "`NumberDataPoint` with an integer value (`as_int`, sfixed64 — exact above 2^53)."
  @spec number_point_int(binary(), integer(), integer(), integer()) :: iodata()
  def number_point_int(attrs, start_ns, time_ns, value) do
    [
      fixed64(@ndp_start, start_ns),
      fixed64(@ndp_time, time_ns),
      sfixed64(@ndp_as_int, value),
      attrs
    ]
  end

  @doc "`NumberDataPoint` with a double value."
  @spec number_point_double(binary(), integer(), integer(), float()) :: iodata()
  def number_point_double(attrs, start_ns, time_ns, value) do
    [
      fixed64(@ndp_start, start_ns),
      fixed64(@ndp_time, time_ns),
      double(@ndp_as_double, value),
      attrs
    ]
  end

  @doc """
  `ExponentialHistogramDataPoint`.

  `offset` and `bucket_counts` come straight from the dense `:atomics` array
  with leading and trailing zeros trimmed: OTLP's representation *is* a dense
  array with an offset, so the storage layout and the wire layout agree and no
  conversion happens at all.
  """
  @spec exp_histogram_point(binary(), integer(), integer(), map(), integer(), integer(), [
          non_neg_integer()
        ]) ::
          iodata()
  def exp_histogram_point(attrs, start_ns, time_ns, read, scale, offset, counts) do
    counts_body = Enum.map(counts, &varint/1)

    positive = [
      @buckets_offset,
      zigzag(offset),
      @buckets_counts,
      varint(IO.iodata_length(counts_body)),
      counts_body
    ]

    [
      retag_attributes(attrs, @ehdp_attributes),
      fixed64(@ehdp_start, start_ns),
      fixed64(@ehdp_time, time_ns),
      fixed64(@ehdp_count, read.count),
      double(@ehdp_sum, read.sum),
      @ehdp_scale,
      zigzag(scale),
      fixed64(@ehdp_zero_count, read.zero_count),
      embed(@ehdp_positive, positive),
      min_max(@ehdp_min, read.min),
      min_max(@ehdp_max, read.max)
    ]
  end

  @doc "`HistogramDataPoint` — explicit `le` boundaries, for metrics that declared them."
  @spec histogram_point(binary(), integer(), integer(), map(), [float()], [non_neg_integer()]) ::
          iodata()
  def histogram_point(attrs, start_ns, time_ns, read, bounds, bucket_counts) do
    [
      fixed64(@hdp_start, start_ns),
      fixed64(@hdp_time, time_ns),
      fixed64(@hdp_count, read.count),
      double(@hdp_sum, read.sum),
      packed_fixed64(@hdp_bucket_counts, bucket_counts),
      packed_double(@hdp_explicit_bounds, bounds),
      retag_attributes(attrs, @hdp_attributes),
      min_max(@hdp_min, read.min),
      min_max(@hdp_max, read.max)
    ]
  end

  defp min_max(_tag, nil), do: []
  defp min_max(tag, value), do: double(tag, value)

  defp packed_fixed64(_tag, []), do: []

  defp packed_fixed64(tag, values) do
    [tag, varint(8 * length(values)), Enum.map(values, &<<&1::little-unsigned-64>>)]
  end

  defp packed_double(_tag, []), do: []

  defp packed_double(tag, values) do
    [tag, varint(8 * length(values)), Enum.map(values, &<<&1 * 1.0::little-float-64>>)]
  end

  # ---------------------------------------------------------------------------
  # Metric / envelope
  # ---------------------------------------------------------------------------

  @doc "A `Metric` carrying `Sum` data points."
  def metric_sum(name, description, unit, points, temporality, monotonic?) do
    data = [
      Enum.map(points, &embed(@sum_data_points, &1)),
      [@sum_temporality, varint(temporality)],
      if(monotonic?, do: [@sum_is_monotonic, varint(1)], else: [])
    ]

    metric(name, description, unit, embed(@metric_sum, data))
  end

  @doc "A `Metric` carrying `Gauge` data points."
  def metric_gauge(name, description, unit, points) do
    metric(
      name,
      description,
      unit,
      embed(@metric_gauge, Enum.map(points, &embed(@gauge_data_points, &1)))
    )
  end

  @doc "A `Metric` carrying `ExponentialHistogram` data points."
  def metric_exp_histogram(name, description, unit, points, temporality) do
    data = [
      Enum.map(points, &embed(@hist_data_points, &1)),
      [@hist_temporality, varint(temporality)]
    ]

    metric(name, description, unit, embed(@metric_exp_histogram, data))
  end

  @doc "A `Metric` carrying explicit-bucket `Histogram` data points."
  def metric_histogram(name, description, unit, points, temporality) do
    data = [
      Enum.map(points, &embed(@hist_data_points, &1)),
      [@hist_temporality, varint(temporality)]
    ]

    metric(name, description, unit, embed(@metric_histogram, data))
  end

  defp metric(name, description, unit, data) do
    [
      string(@metric_name, name),
      string(@metric_description, description),
      string(@metric_unit, unit),
      data
    ]
  end

  @doc """
  Wraps metrics in `ExportMetricsServiceRequest` -> `ResourceMetrics` -> `ScopeMetrics`.

  One resource and one scope: a BEAM node is a single OTLP producer.
  """
  @spec request(map(), {binary(), binary()}, [iodata()]) :: iodata()
  def request(resource, {scope_name, scope_version}, metrics) do
    resource_body =
      resource
      |> Enum.sort()
      |> Enum.map(fn {k, v} ->
        embed(@res_attributes, [
          string(@kv_key, to_string(k)),
          embed(@kv_value, string(@any_string, to_string(v)))
        ])
      end)

    scope_metrics =
      embed(@sm_scope, [string(@scope_name, scope_name), string(@scope_version, scope_version)])

    rm = [
      embed(@rm_resource, resource_body),
      embed(@rm_scope_metrics, [scope_metrics, Enum.map(metrics, &embed(@sm_metrics, &1))])
    ]

    embed(@req_resource_metrics, rm)
  end

  @doc """
  Decodes `ExportMetricsServiceResponse.partial_success`, the only field we read
  back. Returns `{rejected_points, error_message}`.
  """
  @spec partial_success(binary()) :: {non_neg_integer(), binary()}
  def partial_success(<<0x0A, rest::binary>>) do
    {len, rest} = read_varint(rest, 0, 0)
    <<body::binary-size(^len), _::binary>> = rest
    parse_partial(body, 0, "")
  end

  def partial_success(_), do: {0, ""}

  defp parse_partial(<<0x08, rest::binary>>, _rejected, message) do
    {n, rest} = read_varint(rest, 0, 0)
    parse_partial(rest, n, message)
  end

  defp parse_partial(<<0x12, rest::binary>>, rejected, _message) do
    {len, rest} = read_varint(rest, 0, 0)
    <<msg::binary-size(^len), tail::binary>> = rest
    parse_partial(tail, rejected, msg)
  end

  defp parse_partial(_, rejected, message), do: {rejected, message}

  @doc false
  def varint_field_public(tag, n), do: varint_field(tag, n)
end
