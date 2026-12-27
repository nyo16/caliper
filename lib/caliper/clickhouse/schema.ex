defmodule Caliper.ClickHouse.Schema do
  @moduledoc """
  The OpenTelemetry Collector's ClickHouse metrics schema.

  Caliper writes the tables the Collector's `clickhouseexporter` creates,
  column for column, rather than a shape of its own. Two things follow from
  that, and both are the point:

    * Grafana's ClickHouse data source has a **metrics browser** that reads
      exactly these tables (plugin v4.25.0+). Writing them means a working
      metrics UI with no dashboard authoring and no hand-written SQL.
    * A deployment already storing Collector output gets one queryable
      dataset rather than two that have to be unioned by hand.

  The cost is that the schema is upstream's to change. It has been stable
  across exporter versions — the Grafana docs note that only `otel_logs`
  changed between OTel schema 1.2.9 and 1.3.0, with metric tables unchanged —
  and the `RowBinaryWithNamesAndTypes` header makes any drift a named server
  error rather than silent corruption.

  ## Caliper does not create these tables

  `Caliper.Sink.ClickHouse` never issues DDL. A metrics exporter holding
  `CREATE`/`ALTER` on the database it writes to is a privilege most operators
  will not grant, and a wrong automatic migration against a table holding
  months of history is not recoverable. `mix caliper.clickhouse.ddl` prints
  the statements; apply them yourself.

  ## What is not written

  `otel_metrics_summary` has no counterpart: Caliper has no summary metric
  kind, because a summary's quantiles cannot be aggregated across series.

  Exemplars are written as five empty arrays. They are `Nested` columns, so
  every component array in a row must have the same length — five empty ones
  are consistent by construction.
  """

  alias Caliper.ClickHouse.RowBinary, as: RB

  # The twelve identity columns every metrics table starts with, in order.
  # Identical across all of them, which is what lets Grafana `UNION ALL` the
  # tables when it browses metrics.
  @identity [
    {"ResourceAttributes", "Map(LowCardinality(String), String)"},
    {"ResourceSchemaUrl", "String"},
    {"ScopeName", "String"},
    {"ScopeVersion", "String"},
    {"ScopeAttributes", "Map(LowCardinality(String), String)"},
    {"ScopeDroppedAttrCount", "UInt32"},
    {"ScopeSchemaUrl", "String"},
    {"ServiceName", "LowCardinality(String)"},
    {"MetricName", "LowCardinality(String)"},
    {"MetricDescription", "String"},
    {"MetricUnit", "String"},
    {"Attributes", "Map(LowCardinality(String), String)"}
  ]

  @times [
    {"StartTimeUnix", "DateTime"},
    {"TimeUnix", "DateTime"}
  ]

  # `Exemplars Nested(...)` materialises as five dotted array columns under
  # ClickHouse's default `flatten_nested = 1`, and the exporter's own INSERT
  # names them individually.
  @exemplars [
    {"Exemplars.FilteredAttributes", "Array(Map(LowCardinality(String), String))"},
    {"Exemplars.TimeUnix", "Array(DateTime)"},
    {"Exemplars.Value", "Array(Float64)"},
    {"Exemplars.SpanId", "Array(String)"},
    {"Exemplars.TraceId", "Array(String)"}
  ]

  @gauge @identity ++
           @times ++
           [{"Value", "Float64"}, {"Flags", "UInt32"}] ++
           @exemplars

  # `Bool`, not `Boolean`. Both are accepted in DDL and upstream's template
  # writes `Boolean`, but ClickHouse normalises it: `system.columns` reports
  # `Bool`, and the header's declared type is compared verbatim against that.
  # Sending `Boolean` is rejected with
  # "Type of 'IsMonotonic' must be Bool, not Boolean" — which is the
  # `RowBinaryWithNamesAndTypes` check doing its job, and the reason this
  # sink does not use bare `RowBinary`, where the byte would simply have
  # landed in the wrong column.
  @sum @gauge ++
         [
           {"AggregationTemporality", "Int32"},
           {"IsMonotonic", "Bool"}
         ]

  # `Flags` sits *after* the exemplars here, unlike gauge and sum. That is
  # upstream's ordering, not a transcription slip.
  @histogram @identity ++
               @times ++
               [
                 {"Count", "UInt64"},
                 {"Sum", "Float64"},
                 {"BucketCounts", "Array(UInt64)"},
                 {"ExplicitBounds", "Array(Float64)"}
               ] ++
               @exemplars ++
               [
                 {"Flags", "UInt32"},
                 {"Min", "Float64"},
                 {"Max", "Float64"},
                 {"AggregationTemporality", "Int32"}
               ]

  @exponential @identity ++
                 @times ++
                 [
                   {"Count", "UInt64"},
                   {"Sum", "Float64"},
                   {"Scale", "Int32"},
                   {"ZeroCount", "UInt64"},
                   {"PositiveOffset", "Int32"},
                   {"PositiveBucketCounts", "Array(UInt64)"},
                   {"NegativeOffset", "Int32"},
                   {"NegativeBucketCounts", "Array(UInt64)"}
                 ] ++
                 @exemplars ++
                 [
                   {"Flags", "UInt32"},
                   {"Min", "Float64"},
                   {"Max", "Float64"},
                   {"AggregationTemporality", "Int32"}
                 ]

  @columns %{
    gauge: @gauge,
    sum: @sum,
    histogram: @histogram,
    exponential_histogram: @exponential
  }

  @default_tables %{
    gauge: "otel_metrics_gauge",
    sum: "otel_metrics_sum",
    histogram: "otel_metrics_histogram",
    # The exporter's code constant is `_exponential_histogram`, though its own
    # README says `_exp_histogram`. A stock Collector creates this one, and
    # Grafana's data source finds either.
    exponential_histogram: "otel_metrics_exponential_histogram"
  }

  @kinds Map.keys(@columns)

  @typedoc "Which of the four metrics tables a row belongs in."
  @type kind :: :gauge | :sum | :histogram | :exponential_histogram

  @doc "The four tables Caliper writes."
  @spec kinds() :: [kind()]
  def kinds, do: @kinds

  @doc "Column names and declared types, in the order a row must be encoded."
  @spec columns(kind()) :: [{binary(), binary()}]
  def columns(kind), do: Map.fetch!(@columns, kind)

  @doc "The default table name for a kind, before any `:tables` override."
  @spec default_table(kind()) :: binary()
  def default_table(kind), do: Map.fetch!(@default_tables, kind)

  @doc """
  The `RowBinaryWithNamesAndTypes` header for a kind.

  Built at compile time: it is the same bytes on every export, and at a few
  hundred bytes against a batch of thousands of rows its cost is noise.
  """
  @spec header(kind()) :: iodata()
  for {kind, cols} <- @columns do
    names = Enum.map(cols, &elem(&1, 0))
    types = Enum.map(cols, &elem(&1, 1))
    bytes = cols |> then(fn _ -> RB.header(names, types) end) |> IO.iodata_to_binary()

    def header(unquote(kind)), do: unquote(bytes)
  end

  @doc """
  The `INSERT` statement for a kind, naming every column explicitly.

  Explicit rather than `INSERT INTO t VALUES`: the header's names are matched
  against this list, and naming the columns means a table that has grown an
  extra column — someone else's migration, a materialised view's helper —
  still accepts our rows instead of failing on arity.
  """
  @spec insert(kind(), binary(), binary()) :: binary()
  def insert(kind, database, table) do
    names = kind |> columns() |> Enum.map_join(", ", fn {n, _} -> "\"#{n}\"" end)

    "INSERT INTO #{quoted(database)}#{quoted_name(table)} (#{names}) " <>
      "FORMAT RowBinaryWithNamesAndTypes"
  end

  defp quoted(""), do: ""
  defp quoted(database), do: "\"#{database}\"."
  defp quoted_name(table), do: "\"#{table}\""

  @doc """
  `CREATE TABLE` for a kind, matching the Collector exporter's DDL.

  Printed by `mix caliper.clickhouse.ddl`; never executed by the sink.
  """
  @spec ddl(kind(), keyword()) :: binary()
  def ddl(kind, opts \\ []) do
    database = Keyword.get(opts, :database, "otel")
    table = Keyword.get(opts, :tables, %{})[kind] || default_table(kind)
    engine = Keyword.get(opts, :engine, "MergeTree")

    body =
      kind
      |> columns()
      |> Enum.map_join(",\n", fn {name, type} -> "    \"#{name}\" #{type} #{codec(name)}" end)

    """
    CREATE TABLE IF NOT EXISTS #{quoted(database)}#{quoted_name(table)} (
    #{body},
        INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_attr_key mapKeys(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_attr_value mapValues(Attributes) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_time_minmax TimeUnix TYPE minmax GRANULARITY 1
    ) ENGINE = #{engine}#{ttl(opts)}
    PARTITION BY toDate(TimeUnix)
    ORDER BY (ServiceName, MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix)
    SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1\
    """
  end

  # Upstream's codecs, kept so a table created from this DDL and one created
  # by the Collector are the same table.
  defp codec(name) when name in ["StartTimeUnix", "TimeUnix", "Count", "IsMonotonic"],
    do: "CODEC(Delta, ZSTD(3))"

  defp codec(_name), do: "CODEC(ZSTD(3))"

  defp ttl(opts) do
    case Keyword.get(opts, :ttl_days, 0) do
      0 -> ""
      days -> "\nTTL toDateTime(TimeUnix) + toIntervalDay(#{days})"
    end
  end
end
