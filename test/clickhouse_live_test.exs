defmodule Caliper.ClickHouseLiveTest do
  @moduledoc """
  End-to-end against a real ClickHouse.

      docker compose -f docker/docker-compose.yml \\
                     -f docker/docker-compose.clickhouse.yml up -d
      mix test --only integration

  What this proves that the encoder tests cannot: that the bytes are what the
  server reads. A hand-written binary encoder can be perfectly
  self-consistent and still wrong about an endianness or a length prefix, and
  the only authority on that is ClickHouse itself. The rows are inserted
  through the sink and then read back with SQL.
  """
  use ExUnit.Case, async: false

  # `:clickhouse` only, not `:integration` as well: ExUnit's `--only` wins
  # over `--exclude`, so a test carrying both tags cannot be filtered out of
  # an `--only integration` run. Disjoint tags are what let each CI job run
  # exactly the tests its backend supports.
  @moduletag :clickhouse

  alias Caliper.Sink.ClickHouse

  @http "http://localhost:8123"
  @database "otel"

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :ch_live

    integration(Caliper.Test.Fixtures.DemoIntegration, host: "localhost")
  end

  setup_all do
    unless Code.ensure_loaded?(Huginn) do
      raise "these tests need :huginn"
    end

    # Huginn's pool is the host application's to start — it reads
    # `config :huginn, :clickhouse` at boot, or takes a child spec. Starting
    # it here rather than in config keeps the dependency out of every other
    # test run.
    {:ok, _} = Application.ensure_all_started(:huginn)

    start_supervised!(
      {Huginn.Clickhouse.Pool, host: "localhost", port: 9100, database: @database, pool_size: 2}
    )

    :ok
  end

  setup do
    # A fresh marker per test, unique across *invocations* and not only
    # within one: `System.unique_integer/1` restarts with the VM, so against
    # a database that outlives the suite a marker eventually repeats and a
    # query matches rows from a run minutes earlier. Random bytes cannot.
    run = "run-" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    start_supervised!(Reporter)

    # Default options on purpose, which means gzip. Passing `compression: ""`
    # here is what hid a bug where the sink declared gzip to the server while
    # sending raw bytes: every test passed, and a user on defaults got
    # "inflate failed: data error" and no rows at all.
    start_supervised!({
      ClickHouse,
      reporter: Reporter,
      database: @database,
      export_interval: 60_000,
      resource: %{"service.name" => "ch_live", "caliper.run" => run}
    })

    %{run: run}
  end

  # Every test above runs on default options, which means gzip. This one
  # pins the other two settings so a change to either is caught here rather
  # than by a user whose rows silently stop arriving.
  test "an uncompressed sink also inserts", %{run: run} do
    restart_sink(compression: :none, run: run)

    emit(5)
    :ok = ClickHouse.flush(Reporter)

    assert [["1"]] =
             await(
               "SELECT 1 FROM #{@database}.otel_metrics_sum " <>
                 "WHERE ResourceAttributes['caliper.run'] = '#{run}' LIMIT 1"
             )
  end

  test "a deflate sink also inserts", %{run: run} do
    restart_sink(compression: :deflate, run: run)

    emit(5)
    :ok = ClickHouse.flush(Reporter)

    assert [["1"]] =
             await(
               "SELECT 1 FROM #{@database}.otel_metrics_sum " <>
                 "WHERE ResourceAttributes['caliper.run'] = '#{run}' LIMIT 1"
             )
  end

  test "a counter reaches otel_metrics_sum", %{run: run} do
    emit(5)
    emit(5)

    :ok = ClickHouse.flush(Reporter)

    row =
      await_row(
        "SELECT MetricName, Value, IsMonotonic, AggregationTemporality, " <>
          "Attributes['method'], ServiceName, MetricDescription " <>
          "FROM #{@database}.otel_metrics_sum " <>
          "WHERE ResourceAttributes['caliper.run'] = '#{run}' " <>
          "AND MetricName = 'ch_live.demo.requests'"
      )

    assert ["ch_live.demo.requests", value, monotonic, temporality, method, service, doc] = row
    assert value == "2"
    assert monotonic == "true"
    assert temporality == "2"
    assert method == "GET"
    assert service == "ch_live"
    assert doc == "Requests served"
  end

  test "an exponential histogram's buckets survive the round trip", %{run: run} do
    for ms <- [1, 2, 5, 10, 25, 100], do: emit(ms)

    :ok = ClickHouse.flush(Reporter)

    row =
      await_row(
        "SELECT Count, Scale, PositiveOffset, length(PositiveBucketCounts), " <>
          "arraySum(PositiveBucketCounts) + ZeroCount, round(Sum, 3), round(Min, 3), round(Max, 3) " <>
          "FROM #{@database}.otel_metrics_exponential_histogram " <>
          "WHERE ResourceAttributes['caliper.run'] = '#{run}' " <>
          "AND MetricName = 'ch_live.demo.duration'"
      )

    assert [count, scale, _offset, bucket_len, total, sum, min, max] = row

    assert count == "6"
    # Every observation is accounted for by a bucket or the zero bucket.
    assert total == count
    assert String.to_integer(bucket_len) > 0
    assert String.to_integer(scale) > 0
    # Milliseconds: 1+2+5+10+25+100. Exact, not approximate — the export
    # scale folds into the bucket index and the sum stays a float rather than
    # being rounded to an integer, which is the thing that makes sub-
    # millisecond durations sum to zero in some reporters.
    assert number(sum) == 143.0
    assert number(min) == 1.0
    assert number(max) == 100.0
  end

  test "ClickHouse computes a quantile off the stored buckets", %{run: run} do
    for ms <- [1, 2, 5, 10, 25, 100], do: emit(ms)

    :ok = ClickHouse.flush(Reporter)

    # The point of storing the dense array: the distribution is queryable in
    # SQL, not just displayable.
    [[bounded]] =
      await(
        "SELECT arraySum(PositiveBucketCounts) " <>
          "FROM #{@database}.otel_metrics_exponential_histogram " <>
          "WHERE ResourceAttributes['caliper.run'] = '#{run}' " <>
          "AND MetricName = 'ch_live.demo.duration'"
      )

    assert String.to_integer(bounded) > 0
  end

  test "a gauge reaches otel_metrics_gauge", %{run: run} do
    # The fixture's poller runs every 50ms.
    Process.sleep(200)
    :ok = ClickHouse.flush(Reporter)

    row =
      await_row(
        "SELECT MetricName, Value, MetricUnit FROM #{@database}.otel_metrics_gauge " <>
          "WHERE ResourceAttributes['caliper.run'] = '#{run}' " <>
          "AND MetricName = 'ch_live.demo.uptime'"
      )

    assert ["ch_live.demo.uptime", "42", "s"] = row
  end

  test "resource and point attributes are both queryable", %{run: run} do
    emit(5)
    :ok = ClickHouse.flush(Reporter)

    [[service, method, status]] =
      await(
        "SELECT ResourceAttributes['service.name'], Attributes['method'], Attributes['status'] " <>
          "FROM #{@database}.otel_metrics_sum " <>
          "WHERE ResourceAttributes['caliper.run'] = '#{run}' " <>
          "AND MetricName = 'ch_live.demo.requests' LIMIT 1"
      )

    assert service == "ch_live"
    assert method == "GET"
    assert status == "200"
  end

  test "timestamps land in the present, not 1970", %{run: run} do
    emit(5)
    :ok = ClickHouse.flush(Reporter)

    [[delta]] =
      await(
        "SELECT abs(toInt64(now()) - toInt64(TimeUnix)) " <>
          "FROM #{@database}.otel_metrics_sum " <>
          "WHERE ResourceAttributes['caliper.run'] = '#{run}' LIMIT 1"
      )

    assert String.to_integer(delta) < 120
  end

  # ---------------------------------------------------------------------------

  # The sink's child id is the push engine's, `{Caliper.Sink.Push, reporter,
  # sink}`, and its process is named after the reporter — so a differently
  # configured one has to replace it rather than run alongside it.
  defp restart_sink(opts) do
    run = Keyword.fetch!(opts, :run)
    stop_supervised!({Caliper.Sink.Push, Reporter, :clickhouse})

    start_supervised!(
      {ClickHouse,
       reporter: Reporter,
       database: @database,
       export_interval: 60_000,
       compression: Keyword.fetch!(opts, :compression),
       resource: %{"service.name" => "ch_live", "caliper.run" => run}}
    )
  end

  defp emit(ms) do
    native = :erlang.convert_time_unit(ms, :millisecond, :native)

    :telemetry.execute([:demo, :http, :stop], %{duration: native, resp_bytes: 128}, %{
      method: "GET",
      conn: %{status: 200}
    })
  end

  # `async_insert` acknowledges after the flush, but the row is only visible
  # to a SELECT once the part is written, so a first query can legitimately
  # miss it.
  defp await_row(sql, attempts \\ 20) do
    case await(sql, attempts) do
      [row | _] -> row
      [] -> flunk("no row for:\n#{sql}")
    end
  end

  defp await(sql, attempts \\ 20)

  defp await(sql, 0), do: flunk("no rows after waiting for:\n#{sql}")

  defp await(sql, attempts) do
    case query(sql) do
      [] ->
        Process.sleep(250)
        await(sql, attempts - 1)

      rows ->
        rows
    end
  end

  # ClickHouse drops a trailing `.0`, so a Float64 of 143 comes back as
  # "143". `String.to_float/1` rejects that.
  defp number(text) do
    {value, ""} = Float.parse(text)
    value
  end

  defp query(sql) do
    {:ok, _} = Application.ensure_all_started(:inets)
    url = @http <> "/?query=" <> URI.encode_www_form(sql <> " FORMAT TSV")

    case :httpc.request(:get, {String.to_charlist(url), []}, [{:timeout, 5_000}],
           body_format: :binary
         ) do
      {:ok, {{_, 200, _}, _, body}} ->
        body
        |> String.split("\n", trim: true)
        |> Enum.map(&String.split(&1, "\t"))

      {:ok, {{_, status, _}, _, body}} ->
        flunk("ClickHouse #{status}: #{body}")

      {:error, reason} ->
        flunk("ClickHouse unreachable: #{inspect(reason)}")
    end
  end
end
