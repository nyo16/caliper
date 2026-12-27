defmodule Caliper.ClickHouseTest do
  use ExUnit.Case, async: false

  alias Caliper.ClickHouse.Encode
  alias Caliper.ClickHouse.Schema
  alias Caliper.Sink.Push
  alias Caliper.Test.RowBinaryReader, as: Reader

  setup do
    start_supervised!(Caliper.Test.Fixtures.Reporter)
    :ok
  end

  describe "the schema" do
    test "matches the Collector exporter's column counts" do
      # The whole point of this schema is that it is upstream's, so the one
      # thing worth pinning is the shape: a column added or dropped here
      # means rows stop lining up with a table the Collector created.
      assert length(Schema.columns(:gauge)) == 21
      assert length(Schema.columns(:sum)) == 23
      assert length(Schema.columns(:histogram)) == 27
      assert length(Schema.columns(:exponential_histogram)) == 31
    end

    test "every table starts with the same twelve identity columns" do
      # Grafana's metrics browser UNIONs the four tables, which only works
      # while their leading columns agree.
      identity =
        Enum.map(Schema.kinds(), fn kind ->
          Schema.columns(kind) |> Enum.take(12) |> Enum.map(&elem(&1, 0))
        end)

      assert [first | rest] = identity
      assert Enum.all?(rest, &(&1 == first))
      assert List.first(first) == "ResourceAttributes"
      assert List.last(first) == "Attributes"
    end

    test "the header declares names and types the reader can parse back" do
      for kind <- Schema.kinds() do
        {columns, rows} = Reader.decode(IO.iodata_to_binary(Schema.header(kind)))

        assert rows == [], "a bare header carries no rows"
        assert columns == Schema.columns(kind)
      end
    end

    test "the INSERT names every column, in order" do
      sql = Schema.insert(:sum, "otel", "otel_metrics_sum")

      names = Schema.columns(:sum) |> Enum.map(&elem(&1, 0))
      assert sql =~ "INSERT INTO \"otel\".\"otel_metrics_sum\""
      assert String.ends_with?(sql, "FORMAT RowBinaryWithNamesAndTypes")

      # Order matters: the header is positional within the names it declares.
      listed =
        sql
        |> String.replace(~r/^.*?\(|\) FORMAT.*$/s, "")
        |> String.split(", ")
        |> Enum.map(&String.trim(&1, "\""))

      assert listed == names
    end
  end

  describe "encoding a snapshot" do
    test "routes each metric kind to its own table" do
      emit(5)
      :telemetry.execute([:demo, :cache], %{}, %{result: "hit"})

      kinds = snapshot() |> rows_by_kind() |> Map.keys() |> Enum.sort()

      # Counters and the byte sum are sums; the poller's gauges are gauges;
      # the duration histogram is exponential by default.
      assert :sum in kinds
      assert :gauge in kinds
      assert :exponential_histogram in kinds
    end

    test "a sum row round trips through an independent reader" do
      emit(5)
      emit(5)

      row = one_row(:sum, "caliper.demo.requests")

      assert row["MetricName"] == "caliper.demo.requests"
      assert row["MetricDescription"] == "Requests served"
      assert row["Value"] == 2.0
      assert row["IsMonotonic"] == true
      # 2 is the OTLP enum for cumulative, which is this sink's default.
      assert row["AggregationTemporality"] == 2
      assert row["Attributes"] == %{"method" => "GET", "status" => "200"}
      assert row["ServiceName"] == "caliper"
      assert row["ScopeName"] == "caliper"
      assert row["Flags"] == 0
    end

    test "an exponential histogram carries the dense bucket array and its offset" do
      for ms <- [1, 2, 5, 10, 25], do: emit(ms)

      row = one_row(:exponential_histogram, "caliper.demo.duration")

      assert row["Count"] == 5
      assert row["Sum"] > 0
      assert Enum.sum(row["PositiveBucketCounts"]) + row["ZeroCount"] == row["Count"]
      # Caliper records nothing below zero, so the negative side is empty and
      # its offset is zero rather than absent — the columns are not nullable.
      assert row["NegativeBucketCounts"] == []
      assert row["NegativeOffset"] == 0
      assert row["Min"] > 0
      assert row["Max"] >= row["Min"]
    end

    test "an explicit histogram has one more bucket count than it has bounds" do
      for ms <- [1, 5, 50], do: emit(ms)

      row = one_row(:histogram, "caliper.demo.duration", histograms: :explicit)

      assert length(row["BucketCounts"]) == length(row["ExplicitBounds"]) + 1
      assert Enum.sum(row["BucketCounts"]) == row["Count"]
    end

    test "exemplar arrays are present and equal length" do
      emit(5)
      row = one_row(:sum, "caliper.demo.requests")

      # They are Nested columns: a row's component arrays must all have the
      # same length or ClickHouse rejects the insert.
      lengths =
        for name <- [
              "Exemplars.FilteredAttributes",
              "Exemplars.TimeUnix",
              "Exemplars.Value",
              "Exemplars.SpanId",
              "Exemplars.TraceId"
            ],
            do: length(row[name])

      assert lengths == [0, 0, 0, 0, 0]
    end

    test "timestamps are whole seconds, not nanoseconds" do
      emit(5)
      row = one_row(:sum, "caliper.demo.requests")

      # The column is DateTime, so a nanosecond value would overflow UInt32
      # and land somewhere in 1970. Sanity-check it is a plausible now.
      now = System.system_time(:second)
      assert_in_delta row["TimeUnix"], now, 120
    end

    test "a delta export says so in every row" do
      emit(5)

      row = one_row(:sum, "caliper.demo.requests", temporality: :delta)

      assert row["AggregationTemporality"] == 1
    end

    test "resource attributes land on every row" do
      emit(5)
      emit(5)
      :telemetry.execute([:demo, :cache], %{}, %{result: "hit"})

      rows = snapshot() |> rows_by_kind() |> Map.get(:sum) |> Enum.map(& &1)

      assert length(rows) > 1

      for row <- rows do
        assert row["ResourceAttributes"]["service.name"] == "caliper"
      end
    end
  end

  describe "the encoding is not general-purpose" do
    test "a non-ClickHouse sink is rejected at boot, not at the first export" do
      # Its payloads are tagged with a destination table; any other transport
      # expects bytes. Accepting it here and failing on the first export
      # would turn a configuration mistake into a runtime one.
      assert_raise ArgumentError, ~r/only valid on Caliper.Sink.ClickHouse/, fn ->
        Caliper.Sink.Push.init(
          reporter: Caliper.Test.Fixtures.Reporter,
          sink: :kafka,
          label: "Kafka",
          suffix: Kafka,
          transport: Caliper.Sink.Kafka.Transport,
          encoding: :clickhouse
        )
      end
    end
  end

  describe "chunking" do
    test "never mixes tables in one chunk" do
      emit(5)
      :telemetry.execute([:demo, :cache], %{}, %{result: "hit"})

      {rows, _prev} = Encode.encode(snapshot(), state())

      # A budget small enough to split everything: each chunk must still be
      # homogeneous, because one INSERT addresses one table.
      for chunk <- Push.chunk(rows, 50) do
        assert chunk |> Enum.map(&elem(&1, 0)) |> Enum.uniq() |> length() == 1
      end
    end

    test "groups a table's rows together when the budget allows" do
      for _ <- 1..5, do: emit(5)

      {rows, _prev} = Encode.encode(snapshot(), state())
      chunks = Push.chunk(rows, :infinity)

      # One chunk per distinct table, not one per row.
      assert length(chunks) == rows |> Enum.map(&elem(&1, 0)) |> Enum.uniq() |> length()
    end
  end

  # ---------------------------------------------------------------------------

  defp emit(ms) do
    native = :erlang.convert_time_unit(ms, :millisecond, :native)

    :telemetry.execute([:demo, :http, :stop], %{duration: native, resp_bytes: 128}, %{
      method: "GET",
      conn: %{status: 200}
    })
  end

  defp snapshot, do: Caliper.Snapshot.take(Caliper.Test.Fixtures.Reporter, sink: :clickhouse)

  defp state(opts \\ []) do
    %{
      temporality: Keyword.get(opts, :temporality, :cumulative),
      histograms: Keyword.get(opts, :histograms, :exponential),
      prev: %{},
      window_start: System.system_time(:nanosecond) - 1_000_000_000,
      scope: {"caliper", "0.1.0"}
    }
  end

  # Encodes, then decodes each table's rows back through the independent
  # reader by prepending that table's header — which is exactly the payload
  # the sink sends.
  defp rows_by_kind(snapshot, opts \\ []) do
    {rows, _prev} = Encode.encode(snapshot, state(opts))

    rows
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Map.new(fn {kind, encoded} ->
      payload = IO.iodata_to_binary([Schema.header(kind), encoded])
      {kind, Reader.decode_maps(payload)}
    end)
  end

  defp one_row(kind, metric_name, opts \\ []) do
    row =
      snapshot()
      |> rows_by_kind(opts)
      |> Map.fetch!(kind)
      |> Enum.find(&(&1["MetricName"] == metric_name))

    assert row, "no #{kind} row named #{metric_name}"
    row
  end
end
