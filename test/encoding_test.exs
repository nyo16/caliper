defmodule Caliper.EncodingTest do
  @moduledoc """
  The two non-protobuf encodings, verified by decoding them.

  The Avro reader here is written from the format spec rather than from the
  encoder, so a bug shared between the two would have to be a bug in Avro
  itself. That is the same standard `test/support/pb_reader.ex` holds the
  protobuf encoder to.
  """

  use ExUnit.Case, async: false

  import Bitwise

  alias Caliper.Avro
  alias Caliper.OTLP.Json
  alias Caliper.Sink.Push
  alias Caliper.Snapshot
  alias Caliper.Test.Fixtures.Reporter

  setup do
    start_supervised!(Reporter)

    Caliper.inc(Reporter, :signups, plan: "pro")
    Caliper.inc(Reporter, :signups, plan: "pro")
    Caliper.inc(Reporter, :signups, plan: "free")
    for n <- [50, 500, 5_000], do: Caliper.observe(Reporter, :payload, n, [])

    # `payload` declares explicit boundaries, so it exercises the classic
    # histogram branch. The demo integration's duration metric is the
    # exponential one, and needs a real event to exist at all.
    ms = :erlang.convert_time_unit(1, :millisecond, :native)

    for v <- [1, 25, 400] do
      :telemetry.execute([:demo, :http, :stop], %{duration: v * ms, resp_bytes: 1}, %{
        method: "GET",
        conn: %{status: 200}
      })
    end

    :ok
  end

  defp state(overrides \\ []) do
    Enum.into(overrides, %{
      temporality: :cumulative,
      histograms: :exponential,
      prev: %{},
      window_start: System.system_time(:nanosecond)
    })
  end

  defp snapshot, do: Snapshot.take(Reporter, sink: :test)

  # ---------------------------------------------------------------------------
  # OTLP/JSON
  # ---------------------------------------------------------------------------

  describe "OTLP/JSON" do
    test "decodes to the documented request shape" do
      {metrics, _prev} = Json.encode(snapshot(), state())

      decoded =
        %{}
        |> Json.request({"caliper", "test"}, metrics)
        |> IO.iodata_to_binary()
        |> JSON.decode!()

      assert [%{"scopeMetrics" => [scope]}] = decoded["resourceMetrics"]
      assert scope["scope"] == %{"name" => "caliper", "version" => "test"}
      refute scope["metrics"] == []

      names = Enum.map(scope["metrics"], & &1["name"])
      assert "caliper_signups" in names or Enum.any?(names, &String.contains?(&1, "signups"))
    end

    test "64-bit fields are strings, because a JSON number is a double" do
      {metrics, _prev} = Json.encode(snapshot(), state())

      point =
        metrics
        |> decode_metrics()
        |> Enum.find(& &1["sum"])
        |> get_in(["sum", "dataPoints"])
        |> hd()

      # A nanosecond timestamp does not survive a double, so the protobuf
      # JSON mapping requires these as strings. A consumer that parses them
      # as numbers silently loses precision.
      assert is_binary(point["timeUnixNano"])
      assert is_binary(point["startTimeUnixNano"])
      assert is_binary(point["asInt"])
      assert String.to_integer(point["asInt"]) >= 1
    end

    # The fixture's `payload` metric declares explicit `le` boundaries, so it
    # encodes as a classic histogram. The exponential branch is covered by
    # the demo integration's duration metric in the same snapshot.
    test "an explicit histogram carries bounds and counts as strings" do
      {metrics, _prev} = Json.encode(snapshot(), state())

      hist =
        decode_metrics(metrics)
        |> Enum.find(&(&1["histogram"] && String.contains?(&1["name"], "payload")))

      point = hd(hist["histogram"]["dataPoints"])

      assert String.to_integer(point["count"]) == 3
      assert point["sum"] == 5550.0
      assert point["explicitBounds"] == [100.0, 1000.0, 10_000.0]
      # One more count than bounds: the last is the +Inf bucket.
      assert length(point["bucketCounts"]) == length(point["explicitBounds"]) + 1
      assert Enum.all?(point["bucketCounts"], &is_binary/1)
    end

    test "an exponential histogram carries scale, offset and zeroCount" do
      {metrics, _prev} = Json.encode(snapshot(), state())

      case Enum.find(decode_metrics(metrics), & &1["exponentialHistogram"]) do
        nil ->
          flunk("no exponential histogram in the snapshot")

        hist ->
          point = hd(hist["exponentialHistogram"]["dataPoints"])

          assert is_integer(point["scale"])
          assert is_binary(point["zeroCount"])
          assert is_integer(point["positive"]["offset"])
      end
    end

    test "the delta checkpoint behaves as it does for protobuf" do
      st = state(temporality: :delta)
      {_metrics, prev} = Json.encode(snapshot(), st)

      st = %{st | prev: prev}
      {metrics, _} = Json.encode(snapshot(), st)

      # Nothing moved between the two encodes, so no accumulating series
      # contributes to the second window. Gauges are exempt: a gauge is a
      # reading, not an accumulation, so it is reported every time.
      for metric <- decode_metrics(metrics) do
        assert Map.has_key?(metric, "gauge"),
               "#{metric["name"]} emitted a delta point with nothing to report"
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Avro
  # ---------------------------------------------------------------------------

  # Both of these reproduce defects that the whole suite passed through: the
  # Prometheus and OTLP-protobuf paths read pre-rendered labels, so only the
  # two encodings that rebuild them from `series.tags` were affected.
  describe "labels rebuilt from the snapshot" do
    defmodule Globals do
      @moduledoc false
      use Caliper, otp_app: :caliper

      counter(:hits, doc: "Hits", tags: [kind: ~w(a b)])
    end

    setup do
      start_supervised!({Globals, global_tags: [env: "prod", region: "eu-west-1"]})
      Caliper.inc(Globals, :hits, kind: "a")
      :ok
    end

    defp globals_state do
      %{
        temporality: :cumulative,
        histograms: :exponential,
        prev: %{},
        window_start: System.system_time(:nanosecond)
      }
    end

    test "OTLP/JSON carries global tags, not only the per-metric ones" do
      snapshot = Snapshot.take(Globals, sink: :test)
      {metrics, _prev} = Json.encode(snapshot, globals_state())

      attrs =
        metrics
        |> decode_metrics()
        |> Enum.find(&String.contains?(&1["name"], "hits"))
        |> get_in(["sum", "dataPoints"])
        |> hd()
        |> Map.fetch!("attributes")
        |> Map.new(fn %{"key" => k, "value" => %{"stringValue" => v}} -> {k, v} end)

      # Without the globals a consumer cannot tell prod from staging, and
      # silently merges them when grouping by name and attributes.
      assert attrs["env"] == "prod"
      assert attrs["region"] == "eu-west-1"
      assert attrs["kind"] == "a"
    end

    test "Avro carries global tags too" do
      snapshot = Snapshot.take(Globals, sink: :test)
      {datums, _prev} = Avro.Encode.encode(snapshot, globals_state())

      attrs =
        datums
        |> Enum.map(&(&1 |> IO.iodata_to_binary() |> read_record()))
        |> Enum.find(&String.contains?(&1.name, "hits"))
        |> Map.fetch!(:attributes)

      assert attrs["env"] == "prod"
      assert attrs["region"] == "eu-west-1"
      assert attrs["kind"] == "a"
    end

    test "a non-binary tag value is converted, not raised on" do
      # `to_string/1` raises on a tuple and renders a charlist as text; the
      # library's `Naming.to_str/1` is total. A raise here would reach
      # `Push.export/1`, which has no rescue, so the sink would die and take
      # the delta checkpoint with it.
      for value <- [{1, 2}, ~c"hi", %{a: 1}, :an_atom, 42] do
        assert is_binary(Caliper.Naming.to_str(value))
      end

      assert Caliper.Naming.to_str(~c"hi") == "104,105"
    end
  end

  describe "Avro" do
    test "the schema is valid JSON with one union covering every metric kind" do
      schema = JSON.decode!(Avro.Schema.json())

      assert schema["type"] == "record"
      assert schema["name"] == "MetricPoint"

      value = Enum.find(schema["fields"], &(&1["name"] == "value"))
      branches = value["type"]

      assert "null" in branches
      assert "long" in branches
      assert "double" in branches

      records = for b <- branches, is_map(b), do: b["name"]
      assert "Histogram" in records
      assert "ExponentialHistogram" in records
    end

    # A union is encoded as its branch *index*, and a record's fields are
    # encoded positionally with no names on the wire. Reordering either
    # silently reinterprets every datum ever written, and every other test
    # here would still pass because the reader is written against the same
    # order. `schema.ex` calls this the wire contract; this is the test that
    # makes it one.
    test "the field and union order is pinned, because it is the wire format" do
      schema = JSON.decode!(Avro.Schema.json())

      assert Enum.map(schema["fields"], & &1["name"]) == [
               "name",
               "description",
               "unit",
               "kind",
               "temporality",
               "monotonic",
               "start_time_unix_nano",
               "time_unix_nano",
               "resource",
               "attributes",
               "value"
             ]

      branches =
        schema["fields"]
        |> Enum.find(&(&1["name"] == "value"))
        |> Map.fetch!("type")
        |> Enum.map(fn
          branch when is_binary(branch) -> branch
          branch -> branch["name"]
        end)

      assert branches == ["null", "long", "double", "Histogram", "ExponentialHistogram"]

      # The encoder's indices must agree with that order.
      assert Avro.Schema.union_index(:null) == 0
      assert Avro.Schema.union_index(:long) == 1
      assert Avro.Schema.union_index(:double) == 2
      assert Avro.Schema.union_index(:histogram) == 3
      assert Avro.Schema.union_index(:exp_histogram) == 4

      # And the enums a consumer switches on.
      kind = Enum.find(schema["fields"], &(&1["name"] == "kind"))
      assert kind["type"]["symbols"] == ["SUM", "GAUGE", "HISTOGRAM", "EXPONENTIAL_HISTOGRAM"]

      temporality = Enum.find(schema["fields"], &(&1["name"] == "temporality"))
      assert temporality["type"]["symbols"] == ["CUMULATIVE", "DELTA"]
    end

    test "every data point decodes, and the union branch matches the kind" do
      {datums, _prev} = Avro.Encode.encode(snapshot(), state())

      refute datums == []

      records = Enum.map(datums, &(&1 |> IO.iodata_to_binary() |> read_record()))

      for r <- records do
        assert is_binary(r.name)
        assert r.kind in 0..3
        assert r.time > 0
      end

      # A counter is the `long` branch of the union.
      counter = Enum.find(records, &(&1.kind == 0))
      assert counter.value_branch == 1
      assert counter.value >= 1

      # `payload` declares explicit boundaries, so it is the Histogram record
      # rather than the exponential one — branch 3, kind HISTOGRAM.
      hist = Enum.find(records, &(&1.kind == 2 and String.contains?(&1.name, "payload")))
      assert hist.value_branch == 3
      assert hist.value.count == 3
      assert hist.value.sum == 5550.0
      assert length(hist.value.counts) == length(hist.value.bounds) + 1
    end

    test "attributes survive as a map" do
      {datums, _prev} = Avro.Encode.encode(snapshot(), state())

      records = Enum.map(datums, &(&1 |> IO.iodata_to_binary() |> read_record()))
      plans = records |> Enum.map(& &1.attributes["plan"]) |> Enum.reject(&is_nil/1)

      assert "pro" in plans
      assert "free" in plans
    end

    test "OCF framing writes a header carrying the schema" do
      {datums, _prev} = Avro.Encode.encode(snapshot(), state())
      framed = datums |> Avro.Encode.frame(:ocf) |> IO.iodata_to_binary()

      # The magic bytes an Avro reader looks for.
      assert <<"Obj", 1, rest::binary>> = framed
      assert String.contains?(rest, "avro.schema")
      assert String.contains?(rest, "MetricPoint")
    end

    test "Confluent framing is five bytes carrying the schema id" do
      {datums, _prev} = Avro.Encode.encode(snapshot(), state())

      framed =
        datums |> Avro.Encode.frame(:confluent, schema_id: 42) |> IO.iodata_to_binary()

      assert <<0, 42::big-32, body::binary>> = framed
      assert byte_size(body) == IO.iodata_length(datums)
    end

    test "raw framing adds nothing at all" do
      {datums, _prev} = Avro.Encode.encode(snapshot(), state())

      assert IO.iodata_to_binary(Avro.Encode.frame(datums, :raw)) ==
               IO.iodata_to_binary(datums)
    end
  end

  # ---------------------------------------------------------------------------
  # Wiring
  # ---------------------------------------------------------------------------

  describe "the push loop" do
    test "rejects an encoding it does not have" do
      Process.flag(:trap_exit, true)

      # The check runs in `init/1`, so it surfaces as a start failure rather
      # than a raise in the caller.
      assert {:error, {%ArgumentError{message: message}, _stacktrace}} =
               Push.start_link(
                 reporter: Reporter,
                 sink: :bogus,
                 suffix: Bogus,
                 label: "Bogus",
                 transport: Caliper.Sink.OTLP.Transport,
                 encoding: :protobuf3
               )

      assert message =~ "unknown encoding :protobuf3"
    end
  end

  # ---------------------------------------------------------------------------
  # A minimal Avro reader, written from the format rather than the encoder
  # ---------------------------------------------------------------------------

  defp read_record(binary) do
    {name, rest} = read_string(binary)
    {_description, rest} = read_string(rest)
    {_unit, rest} = read_string(rest)
    {kind, rest} = read_long(rest)
    {_temporality, rest} = read_long(rest)
    {_monotonic, rest} = read_boolean(rest)
    {_start, rest} = read_long(rest)
    {time, rest} = read_long(rest)
    {_resource, rest} = read_map(rest)
    {attributes, rest} = read_map(rest)
    {branch, rest} = read_long(rest)
    {value, _rest} = read_value(branch, rest)

    %{
      name: name,
      kind: kind,
      time: time,
      attributes: attributes,
      value_branch: branch,
      value: value
    }
  end

  defp read_value(1, bin), do: read_long(bin)
  defp read_value(2, bin), do: read_double(bin)

  defp read_value(4, bin) do
    {count, rest} = read_long(bin)
    {sum, rest} = read_double(rest)
    {_min, rest} = read_optional_double(rest)
    {_max, rest} = read_optional_double(rest)
    {_scale, rest} = read_long(rest)
    {_zero, rest} = read_long(rest)
    {_offset, rest} = read_long(rest)
    {counts, rest} = read_array(rest, &read_long/1)

    {%{count: count, sum: sum, counts: counts}, rest}
  end

  defp read_value(3, bin) do
    {count, rest} = read_long(bin)
    {sum, rest} = read_double(rest)
    {_min, rest} = read_optional_double(rest)
    {_max, rest} = read_optional_double(rest)
    {bounds, rest} = read_array(rest, &read_double/1)
    {counts, rest} = read_array(rest, &read_long/1)

    {%{count: count, sum: sum, bounds: bounds, counts: counts}, rest}
  end

  # Avro varint, then zigzag back to a signed integer.
  defp read_long(binary), do: read_varint(binary, 0, 0)

  defp read_varint(<<byte, rest::binary>>, acc, shift) do
    acc = acc ||| (byte &&& 0x7F) <<< shift

    if (byte &&& 0x80) == 0 do
      {unzigzag(acc >>> 1, acc), rest}
    else
      read_varint(rest, acc, shift + 7)
    end
  end

  defp unzigzag(magnitude, raw) do
    if (raw &&& 1) == 1, do: -magnitude - 1, else: magnitude
  end

  defp read_string(binary) do
    {len, rest} = read_long(binary)
    <<value::binary-size(len), rest::binary>> = rest
    {value, rest}
  end

  defp read_double(<<value::little-float-64, rest::binary>>), do: {value, rest}

  defp read_boolean(<<0, rest::binary>>), do: {false, rest}
  defp read_boolean(<<1, rest::binary>>), do: {true, rest}

  defp read_optional_double(<<0, rest::binary>>), do: {nil, rest}
  defp read_optional_double(<<2, rest::binary>>), do: read_double(rest)

  defp read_map(binary) do
    {count, rest} = read_long(binary)

    if count == 0 do
      {%{}, rest}
    else
      {pairs, rest} =
        Enum.reduce(1..count, {[], rest}, fn _, {acc, rest} ->
          {k, rest} = read_string(rest)
          {v, rest} = read_string(rest)
          {[{k, v} | acc], rest}
        end)

      # The terminating zero-length block.
      {0, rest} = read_long(rest)
      {Map.new(pairs), rest}
    end
  end

  defp read_array(binary, reader) do
    {count, rest} = read_long(binary)

    if count == 0 do
      {[], rest}
    else
      {items, rest} =
        Enum.reduce(1..count, {[], rest}, fn _, {acc, rest} ->
          {item, rest} = reader.(rest)
          {[item | acc], rest}
        end)

      {0, rest} = read_long(rest)
      {Enum.reverse(items), rest}
    end
  end

  defp decode_metrics(metrics) do
    Enum.map(metrics, &(&1 |> IO.iodata_to_binary() |> JSON.decode!()))
  end
end
