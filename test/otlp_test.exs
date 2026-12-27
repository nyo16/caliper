defmodule Caliper.OTLPTest do
  @moduledoc """
  The hand-written OTLP encoder is verified two ways:

    * structurally, with a minimal protobuf reader in `test/support/pb_reader.ex`
      that walks the wire format without any knowledge of our encoder;
    * end to end, by pushing to a real `otel/opentelemetry-collector-contrib`
      and reading back what it re-exposes. Tagged `:integration`, excluded by
      default, run with `mix test --only integration` while the compose stack
      in `docker/` is up.
  """

  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Caliper.OTLP.Proto
  alias Caliper.Test.PBReader

  describe "wire primitives" do
    test "varint matches the base-128 encoding" do
      assert bin(Proto.varint(0)) == <<0>>
      assert bin(Proto.varint(1)) == <<1>>
      assert bin(Proto.varint(127)) == <<127>>
      assert bin(Proto.varint(128)) == <<0x80, 0x01>>
      assert bin(Proto.varint(300)) == <<0xAC, 0x02>>
      assert bin(Proto.varint(0xFFFFFFFF)) == <<0xFF, 0xFF, 0xFF, 0xFF, 0x0F>>
    end

    test "zigzag matches the sint32 mapping" do
      assert bin(Proto.zigzag(0)) == <<0>>
      assert bin(Proto.zigzag(-1)) == <<1>>
      assert bin(Proto.zigzag(1)) == <<2>>
      assert bin(Proto.zigzag(-2)) == <<3>>
      assert bin(Proto.zigzag(2_147_483_647)) == bin(Proto.varint(4_294_967_294))
    end

    test "proto3 implicit presence omits empty strings" do
      assert bin(Proto.string(0x0A, "")) == <<>>
      assert bin(Proto.string(0x0A, "hi")) == <<0x0A, 2, "hi">>
    end
  end

  describe "attribute blocks" do
    test "encode as repeated KeyValue and survive retagging to another field number" do
      attrs = Proto.attributes([{"method", "GET"}, {"status", "200"}])

      assert [{7, {:bytes, a}}, {7, {:bytes, b}}] = PBReader.fields(attrs)
      assert PBReader.string_kv(a) == {"method", "GET"}
      assert PBReader.string_kv(b) == {"status", "200"}

      # ExponentialHistogramDataPoint puts attributes on field 1, not 7.
      retagged = bin(Proto.retag_attributes(attrs, 0x0A))
      assert [{1, {:bytes, a2}}, {1, {:bytes, b2}}] = PBReader.fields(retagged)
      assert PBReader.string_kv(a2) == {"method", "GET"}
      assert PBReader.string_kv(b2) == {"status", "200"}
    end
  end

  describe "a full export payload" do
    setup do
      start_supervised!(Caliper.Test.Fixtures.Reporter)
      :ok
    end

    test "nests Resource -> Scope -> Metric and keeps every declared field" do
      Caliper.inc(Caliper.Test.Fixtures.Reporter, :signups, plan: "pro")
      Caliper.observe(Caliper.Test.Fixtures.Reporter, :payload, 2_500)
      emit()

      body = encode_once(:cumulative)

      assert [{1, {:bytes, rm}}] = PBReader.fields(body)
      assert [{1, {:bytes, resource}}, {2, {:bytes, sm}}] = PBReader.fields(rm)

      resource_attrs =
        resource
        |> PBReader.fields()
        |> Enum.map(fn {1, {:bytes, kv}} -> PBReader.string_kv(kv) end)
        |> Map.new()

      assert resource_attrs["service.name"] == "caliper"
      assert resource_attrs["telemetry.sdk.name"] == "caliper"

      [{1, {:bytes, scope}} | metric_fields] = PBReader.fields(sm)
      assert [{1, {:bytes, "caliper"}}, {2, {:bytes, _vsn}}] = PBReader.fields(scope)

      metrics =
        Enum.map(metric_fields, fn {2, {:bytes, m}} -> PBReader.metric(m) end)

      by_name = Map.new(metrics, &{&1.name, &1})

      assert %{data: :sum, temporality: 2, monotonic: true} = by_name["caliper.signups"]

      # Not "1". UCUM 1 is the dimensionless *ratio*, and a consumer applying
      # the compatibility rules appends `_ratio` to it — which would rename
      # this counter the moment it passed through a collector, while the
      # Prometheus sink kept calling it `caliper_signups_total`.
      assert by_name["caliper.signups"].unit == ""

      assert %{data: :histogram} = by_name["caliper.payload"]
      assert by_name["caliper.payload"].unit == "By"

      assert %{data: :exponential_histogram} = by_name["caliper.demo.duration"]
      assert by_name["caliper.demo.duration"].unit == "ms"
    end

    test "a declared ratio still carries UCUM 1, so both paths suffix it alike" do
      # The Prometheus sink writes the `_ratio` suffix itself; a collector
      # derives the same suffix from UCUM 1. Dropping the unit here would make
      # the two disagree in the opposite direction.
      {_scale, word, ucum} = Caliper.Naming.unit_info(:ratio)

      assert word == "ratio"
      assert ucum == "1"

      assert {_, nil, ""} = Caliper.Naming.unit_info(:unit)
      assert {_, nil, ""} = Caliper.Naming.unit_info(:count)
    end

    test "exponential histogram carries scale, offset and dense counts summing to count" do
      for ms <- [1, 2, 5, 10, 25, 100, 250], do: emit(ms)

      body = encode_once(:cumulative)
      point = find_exp_point(body, "caliper.demo.duration")

      assert point.count == 7
      assert point.scale == 4
      assert Enum.sum(point.bucket_counts) + point.zero_count == point.count
      assert point.bucket_counts != []
      # Dense array, trimmed: no leading or trailing zero buckets on the wire.
      assert hd(point.bucket_counts) > 0
      assert List.last(point.bucket_counts) > 0
    end

    test "an observation outside the index window still lands in a bucket" do
      # The data model requires sum(bucket_counts) + zero_count == count, and
      # an out-of-window observation is counted. Leaving it out of the buckets
      # produced a point whose own fields contradicted each other — on every
      # push sink, not just one.
      emit(5)
      emit(10_000_000)

      point = find_exp_point(encode_once(:cumulative), "caliper.demo.duration")

      assert point.count == 2
      assert Enum.sum(point.bucket_counts) + point.zero_count == point.count
      # The overflow folds into the highest bucket, so the top of the dense
      # array is where it shows up.
      assert List.last(point.bucket_counts) > 0
    end

    test "exponential indices are expressed in the exported unit" do
      # A 100 ms observation must land in a bucket whose boundaries bracket 100,
      # not one that brackets the raw native-time value.
      for _ <- 1..3, do: emit(100)

      body = encode_once(:cumulative)
      point = find_exp_point(body, "caliper.demo.duration")

      base = :math.pow(2, :math.pow(2, -point.scale))
      idx = point.offset + Enum.find_index(point.bucket_counts, &(&1 > 0))

      lower = :math.pow(base, idx)
      upper = :math.pow(base, idx + 1)

      assert lower < 100.0 and 100.0 <= upper,
             "expected 100 ms in (#{lower}, #{upper}]"
    end

    test "delta temporality subtracts the previous export and tiles the windows" do
      state = state(:delta)

      emit()
      emit()
      {_payload, prev} = Caliper.Sink.OTLP.encode(snapshot(), state)

      state = %{state | prev: prev, window_start: System.system_time(:nanosecond)}

      emit()
      {payload, _} = Caliper.Sink.OTLP.encode(snapshot(), state)

      point =
        payload
        |> Enum.map(&PBReader.metric(bin(&1)))
        |> Enum.find(&(&1.name == "caliper.demo.duration"))
        |> Map.fetch!(:points)
        |> hd()

      assert point.count == 1, "the second export must carry only the new observation"
    end

    test "a delta histogram omits min and max rather than reporting lifetime extremes" do
      state = state(:delta)

      # A fast observation first, so the lifetime minimum is set by a window
      # the second export does not describe.
      emit(1)
      {_payload, prev} = Caliper.Sink.OTLP.encode(snapshot(), state)
      state = %{state | prev: prev, window_start: System.system_time(:nanosecond)}

      # The second window sees only slow observations: 1ms is not its minimum.
      for ms <- [200, 300], do: emit(ms)
      {payload, _} = Caliper.Sink.OTLP.encode(snapshot(), state)

      point =
        payload
        |> Enum.map(&PBReader.metric(bin(&1)))
        |> Enum.find(&(&1.name == "caliper.demo.duration"))
        |> Map.fetch!(:points)
        |> hd()

      assert point.count == 2
      assert point.min == nil, "lifetime min #{inspect(point.min)} is not this window's min"
      assert point.max == nil, "lifetime max #{inspect(point.max)} is not this window's max"
    end

    test "a cumulative histogram still carries min and max" do
      emit(7)
      emit(99)

      point = find_exp_point(encode_once(:cumulative), "caliper.demo.duration")

      assert point.min == 7.0
      assert point.max == 99.0
    end

    test "unchanged cumulative counters emit nothing in delta mode" do
      state = state(:delta)
      emit()

      {_, prev} = Caliper.Sink.OTLP.encode(snapshot(), state)
      state = %{state | prev: prev}

      {payload, _} = Caliper.Sink.OTLP.encode(snapshot(), state)

      names =
        payload
        |> Enum.map(&PBReader.metric(bin(&1)))
        |> Enum.map(& &1.name)

      refute "caliper.demo.requests" in names
    end
  end

  describe "a collector that is down" do
    # An outage lasts minutes and the export loop runs every few seconds, so a
    # line per attempt turns one incident into hundreds of identical warnings —
    # which `Caliper.Integrations.Logger` would then count as an application
    # warning rate.
    setup do
      start_supervised!(Caliper.Test.Fixtures.Reporter)
      emit(5)

      sink =
        start_supervised!({
          Caliper.Sink.OTLP,
          # Nothing listens here.
          reporter: Caliper.Test.Fixtures.Reporter,
          endpoint: "http://localhost:1",
          export_interval: 60_000
        })

      %{sink: sink}
    end

    test "warns once, not once per attempt" do
      log =
        capture_log(fn ->
          for _ <- 1..8, do: :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
        end)

      occurrences = length(String.split(log, "unreachable")) - 1

      assert occurrences == 1,
             "expected one warning for eight failed exports, got #{occurrences}:\n#{log}"
    end

    test "the one warning it does emit names the endpoint and the cause" do
      log =
        capture_log(fn ->
          :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
        end)

      assert log =~ "http://localhost:1"
      assert log =~ "econnrefused"
    end
  end

  describe "an endpoint carrying a credential" do
    setup do
      start_supervised!(Caliper.Test.Fixtures.Reporter)
      emit(5)

      start_supervised!({
        Caliper.Sink.OTLP,
        # Nothing listens here; both forms are accepted by real collectors.
        reporter: Caliper.Test.Fixtures.Reporter,
        endpoint: "http://ignored:s3cr3t-token@localhost:1/v1/metrics?api_key=s3cr3t-query",
        export_interval: 60_000
      })

      :ok
    end

    test "the fault line names the host but not the secret" do
      log =
        capture_log(fn ->
          :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
        end)

      refute log =~ "s3cr3t-token", "userinfo credential leaked into the log"
      refute log =~ "s3cr3t-query", "query credential leaked into the log"

      # Still has to be useful: the operator needs to know which endpoint.
      assert log =~ "localhost:1"
      assert log =~ "/v1/metrics"
      assert log =~ "econnrefused"
    end
  end

  describe "a collector that fails and then recovers" do
    setup do
      # Supervised, and started before Bandit, so teardown stops the server
      # first. A bare `Agent.start_link/1` dies with the test process while a
      # keep-alive connection is still in flight, and the collector answers
      # that last request with a 500.
      flag = start_supervised!(%{id: :flag, start: {Agent, :start_link, [fn -> 503 end]}})
      port = 9_587

      start_supervised!(
        {Bandit, plug: {__MODULE__.Collector, flag}, port: port, startup_log: false}
      )

      start_supervised!(Caliper.Test.Fixtures.Reporter)
      emit(5)

      start_supervised!(
        {Caliper.Sink.OTLP,
         reporter: Caliper.Test.Fixtures.Reporter,
         endpoint: "http://localhost:#{port}",
         export_interval: 60_000}
      )

      %{flag: flag}
    end

    test "a rejecting collector is also reported once", %{flag: _flag} do
      log =
        capture_log(fn ->
          for _ <- 1..5, do: :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
        end)

      assert length(String.split(log, "HTTP 503")) - 1 == 1
    end

    test "recovery is reported with what was missed", %{flag: flag} do
      capture_log(fn ->
        for _ <- 1..3, do: :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
      end)

      Agent.update(flag, fn _ -> 200 end)

      # An operator watching logs cannot otherwise tell a resolved outage from
      # an ongoing silent one.
      recovery =
        capture_log(fn ->
          :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
        end)

      assert recovery =~ "recovered after 3 failed exports"
    end

    test "a changed failure is not swallowed by the previous one", %{flag: flag} do
      capture_log(fn ->
        for _ <- 1..3, do: :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
      end)

      Agent.update(flag, fn _ -> 429 end)

      log =
        capture_log(fn ->
          :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
        end)

      # A 503 that becomes a 429 is new information about the collector.
      assert log =~ "HTTP 429"
    end
  end

  defmodule Collector do
    @moduledoc false
    @behaviour Plug

    @impl true
    def init(flag), do: flag

    @impl true
    def call(conn, flag) do
      {:ok, _body, conn} = Plug.Conn.read_body(conn)
      Plug.Conn.send_resp(conn, Agent.get(flag, & &1), "")
    end
  end

  describe "a `:delta` sink across a collector outage" do
    setup do
      flag = start_supervised!(%{id: :flag, start: {Agent, :start_link, [fn -> 503 end]}})
      test = self()
      port = 9_588

      start_supervised!(
        {Bandit, plug: {__MODULE__.Capturing, {flag, test}}, port: port, startup_log: false}
      )

      start_supervised!(Caliper.Test.Fixtures.Reporter)

      start_supervised!(
        {Caliper.Sink.OTLP,
         reporter: Caliper.Test.Fixtures.Reporter,
         endpoint: "http://localhost:#{port}",
         temporality: :delta,
         export_interval: 60_000}
      )

      %{flag: flag}
    end

    test "increments in a rejected export are not lost", %{flag: flag} do
      reporter = Caliper.Test.Fixtures.Reporter

      # Two increments the collector rejects.
      Caliper.inc(reporter, :signups, plan: "pro")
      Caliper.inc(reporter, :signups, plan: "pro")
      capture_log(fn -> :ok = Caliper.Sink.OTLP.flush(reporter) end)
      assert_receive {:payload, _rejected}, 1_000

      # One more, then the collector comes back.
      Caliper.inc(reporter, :signups, plan: "pro")
      Agent.update(flag, fn _ -> 200 end)
      capture_log(fn -> :ok = Caliper.Sink.OTLP.flush(reporter) end)

      assert_receive {:payload, accepted}, 1_000

      # 3, not 1. A delta window the collector never acknowledged merges into
      # the next one; advancing the checkpoint regardless would have dropped
      # the two increments inside it permanently, because storage is
      # cumulative and the next diff would start from a reading nothing
      # received.
      assert signups_delta(accepted) == 3
    end

    # Sums every point of one metric, straight out of the wire bytes the
    # collector received.
    defp signups_delta(gzipped) do
      [{1, {:bytes, rm}}] = gzipped |> :zlib.gunzip() |> PBReader.fields()
      [{1, {:bytes, _resource}}, {2, {:bytes, sm}}] = PBReader.fields(rm)
      [{1, {:bytes, _scope}} | metric_fields] = PBReader.fields(sm)

      metric_fields
      |> Enum.map(fn {2, {:bytes, m}} -> PBReader.metric(m) end)
      |> Enum.find(&(&1.name == "caliper.signups"))
      |> Map.fetch!(:points)
      |> Enum.map(& &1.value)
      |> Enum.sum()
    end
  end

  defmodule Capturing do
    @moduledoc false
    @behaviour Plug

    @impl true
    def init(state), do: state

    @impl true
    def call(conn, {flag, test}) do
      {:ok, body, conn} = Plug.Conn.read_body(conn)
      send(test, {:payload, body})
      Plug.Conn.send_resp(conn, Agent.get(flag, & &1), "")
    end
  end

  @tag :integration
  test "a real OpenTelemetry collector accepts explicit-histogram payloads" do
    start_supervised!(Caliper.Test.Fixtures.Reporter)

    start_supervised!(
      {Caliper.Sink.OTLP,
       reporter: Caliper.Test.Fixtures.Reporter,
       export_interval: 60_000,
       temporality: :cumulative,
       histograms: :explicit}
    )

    for _ <- 1..12, do: emit(42)
    Caliper.inc(Caliper.Test.Fixtures.Reporter, :signups, plan: "pro")

    :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
    Process.sleep(3_000)

    body = http_get("http://localhost:8889/metrics")

    assert body =~ "caliper_demo_requests_total",
           "collector did not re-expose the pushed counter; got:\n#{String.slice(body, 0, 2000)}"

    assert body =~ "caliper_demo_duration_milliseconds_bucket",
           "collector did not re-expose the histogram; got:\n#{String.slice(body, 0, 3000)}"
  end

  @tag :integration
  test "Prometheus ingests exponential histograms as native histograms" do
    start_supervised!(Caliper.Test.Fixtures.Reporter)

    start_supervised!(
      {Caliper.Sink.OTLP,
       reporter: Caliper.Test.Fixtures.Reporter, export_interval: 60_000, temporality: :cumulative}
    )

    for ms <- [1, 2, 4, 8, 16, 32, 64, 128], do: emit(ms)
    :ok = Caliper.Sink.OTLP.flush(Caliper.Test.Fixtures.Reporter)
    Process.sleep(3_000)

    body =
      http_get(
        "http://localhost:9090/api/v1/query?query=" <>
          URI.encode_www_form("histogram_count(caliper_demo_duration_milliseconds)")
      )

    assert body =~ ~s("status":"success")

    assert body =~ ~s("value"),
           "Prometheus has no native histogram for caliper_demo_duration_milliseconds: #{body}"
  end

  # ---------------------------------------------------------------------------

  defp emit(ms \\ 5) do
    native = :erlang.convert_time_unit(ms, :millisecond, :native)

    :telemetry.execute([:demo, :http, :stop], %{duration: native, resp_bytes: 128}, %{
      method: "GET",
      conn: %{status: 200}
    })
  end

  defp snapshot, do: Caliper.Snapshot.take(Caliper.Test.Fixtures.Reporter, sink: :otlp)

  defp state(temporality, histograms \\ :exponential) do
    %{
      temporality: temporality,
      histograms: histograms,
      prev: %{},
      window_start: System.system_time(:nanosecond) - 1_000_000_000
    }
  end

  defp encode_once(temporality) do
    snap = snapshot()
    {metrics, _prev} = Caliper.Sink.OTLP.encode(snap, state(temporality))
    bin(Proto.request(snap.resource, {"caliper", "0.1.0"}, metrics))
  end

  defp find_exp_point(body, name) do
    [{1, {:bytes, rm}}] = PBReader.fields(body)
    [{1, {:bytes, _}}, {2, {:bytes, sm}}] = PBReader.fields(rm)
    [{1, {:bytes, _scope}} | fields] = PBReader.fields(sm)

    fields
    |> Enum.map(fn {2, {:bytes, m}} -> PBReader.metric(m) end)
    |> Enum.find(&(&1.name == name))
    |> Map.fetch!(:points)
    |> hd()
  end

  defp bin(iodata), do: IO.iodata_to_binary(iodata)

  defp http_get(url) do
    {:ok, _} = Application.ensure_all_started(:inets)

    case :httpc.request(:get, {String.to_charlist(url), []}, [{:timeout, 5_000}],
           body_format: :binary
         ) do
      {:ok, {{_, 200, _}, _, body}} -> body
      other -> flunk("GET #{url} failed: #{inspect(other)}")
    end
  end
end
