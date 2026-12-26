defmodule Caliper.SinkPushTest do
  @moduledoc """
  The export loop behind every push sink.

  Exercised through a recording transport rather than through HTTP, Kafka or
  Pub/Sub, because the properties being checked — that a failed send does not
  advance the delta checkpoint, and that an oversized export is split into
  independently decodable requests — belong to the loop and are identical for
  all three.
  """

  use ExUnit.Case, async: false

  alias Caliper.Sink.Push
  alias Caliper.Test.Fixtures.Reporter
  alias Caliper.Test.PBReader

  defmodule Recorder do
    @moduledoc false
    # A transport that records every payload and fails on command.

    @behaviour Caliper.Sink.Transport

    def start, do: Agent.start_link(fn -> %{sent: [], fail: nil} end, name: __MODULE__)
    def sent, do: Agent.get(__MODULE__, & &1.sent) |> Enum.reverse()
    def fail(error), do: Agent.update(__MODULE__, &%{&1 | fail: error})
    def recover, do: Agent.update(__MODULE__, &%{&1 | fail: nil})

    @impl true
    def init(opts), do: {:ok, %{max: Keyword.get(opts, :max_payload_bytes, :infinity)}}

    @impl true
    def target(_state), do: "recorder"

    @impl true
    def max_payload_bytes(%{max: max}), do: max

    @impl true
    def send(payload, _state) do
      Agent.get_and_update(__MODULE__, fn
        %{fail: nil} = s -> {:ok, %{s | sent: [payload | s.sent]}}
        %{fail: error} = s -> {error, s}
      end)
    end
  end

  setup do
    start_supervised!(Reporter)
    # Supervised so it outlives the sink: `terminate/2` exports on shutdown,
    # and an already-dead recorder would make that export crash.
    start_supervised!(%{id: Recorder, start: {Recorder, :start, []}})
    :ok
  end

  defp start_sink(opts) do
    start_supervised!(
      {Push,
       Keyword.merge(
         [
           reporter: Reporter,
           sink: :recorder,
           suffix: Recorder,
           label: "Recorder",
           transport: Recorder,
           export_interval: 60_000
         ],
         opts
       )}
    )
  end

  defp flush, do: Push.flush(Reporter, Recorder)

  defp emit(n) do
    for _ <- 1..n, do: Caliper.inc(Reporter, :signups, plan: "pro")
  end

  # The number of data points a payload carries, read off the wire rather than
  # inferred, so the assertion cannot drift with the encoder.
  defp point_count(payload) do
    payload
    |> PBReader.fields()
    |> Enum.flat_map(fn
      {1, {:bytes, rm}} -> PBReader.fields(rm)
      _ -> []
    end)
    |> Enum.flat_map(fn
      {2, {:bytes, sm}} -> PBReader.fields(sm)
      _ -> []
    end)
    |> Enum.count(fn {tag, _} -> tag == 2 end)
  end

  describe "chunking" do
    test "an export that fits is one payload" do
      emit(3)
      start_sink([])
      :ok = flush()

      assert length(Recorder.sent()) == 1
    end

    test "an export over the transport's limit is split, and every part decodes alone" do
      emit(3)
      Caliper.observe(Reporter, :payload, 500, [])

      # Small enough that each metric lands in its own request.
      start_sink(max_payload_bytes: 4_100)
      :ok = flush()

      payloads = Recorder.sent()
      assert length(payloads) > 1

      # Each part is a complete ExportMetricsServiceRequest: it carries a
      # resource_metrics (field 1) that a consumer can decode without the
      # others. That is the whole point of splitting at metric boundaries.
      for payload <- payloads do
        assert [{1, {:bytes, _}} | _] = PBReader.fields(payload)
        assert point_count(payload) > 0
      end
    end

    test "chunk/2 keeps every metric and never emits an empty chunk" do
      metrics = for n <- 1..20, do: :binary.copy("x", n * 10)

      chunks = Push.chunk(metrics, 100)

      assert Enum.concat(chunks) == metrics
      refute Enum.any?(chunks, &(&1 == []))
    end

    test "a single metric larger than the budget still goes out, alone" do
      metrics = [:binary.copy("x", 50), :binary.copy("y", 10_000), :binary.copy("z", 50)]

      chunks = Push.chunk(metrics, 4_200)

      assert Enum.concat(chunks) == metrics
      assert [:binary.copy("y", 10_000)] in chunks
    end
  end

  describe "the delta checkpoint" do
    # The bug this guards: advancing the checkpoint on a failed send discards
    # every increment in that window permanently, because storage is
    # cumulative and the next diff starts from a reading the far side never
    # received.
    test "increments in a rejected export are not lost" do
      start_sink(temporality: :delta)

      emit(5)
      Recorder.fail({:error, {:down, :econnrefused}, "recorder is down"})
      :ok = flush()

      assert Recorder.sent() == []

      emit(3)
      Recorder.recover()
      :ok = flush()

      [payload] = Recorder.sent()

      # One window covering both bursts: 5 + 3, not 3.
      assert total_delta(payload) == 8
    end

    test "a successful export advances it, so the next window is only new work" do
      start_sink(temporality: :delta)

      emit(5)
      :ok = flush()
      emit(3)
      :ok = flush()

      assert [first, second] = Recorder.sent()
      assert total_delta(first) == 5
      assert total_delta(second) == 3
    end
  end

  describe "transport failure" do
    test "a failing transport does not take the sink down" do
      sink = start_sink([])

      Recorder.fail({:error, :boom, "boom"})
      :ok = flush()
      Recorder.recover()
      :ok = flush()

      assert Process.alive?(sink)
      assert length(Recorder.sent()) == 1
    end

    # A broker that is not up yet must not take the reporter down with it,
    # and through a `rest_for_one` supervisor, the application behind it. An
    # unreachable metrics backend is not an outage.
    test "a transport that cannot connect leaves the sink running and retries" do
      defmodule Flaky do
        @moduledoc false
        @behaviour Caliper.Sink.Transport

        def start, do: Agent.start_link(fn -> false end, name: __MODULE__)
        def allow, do: Agent.update(__MODULE__, fn _ -> true end)

        @impl true
        def init(_opts) do
          if Agent.get(__MODULE__, & &1), do: {:ok, %{}}, else: {:error, :econnrefused}
        end

        @impl true
        def target(_), do: "flaky"

        @impl true
        def send(_payload, _state), do: :ok
      end

      start_supervised!(%{id: Flaky, start: {Flaky, :start, []}})

      sink =
        start_supervised!(%{
          id: :flaky_sink,
          start:
            {Push, :start_link,
             [
               [
                 reporter: Reporter,
                 sink: :flaky,
                 suffix: Flaky,
                 label: "Flaky",
                 transport: Flaky,
                 export_interval: 60_000
               ]
             ]}
        })

      assert Process.alive?(sink)

      # The broker comes up; the next export connects and succeeds.
      Flaky.allow()
      assert :ok = Push.flush(Reporter, Flaky)
      assert Process.alive?(sink)
    end
  end

  # Sums every integer data point in the request, which for the signups
  # counter is the delta for the window.
  defp total_delta(payload) do
    payload
    |> PBReader.fields()
    |> Enum.flat_map(fn
      {1, {:bytes, rm}} -> PBReader.fields(rm)
      _ -> []
    end)
    |> Enum.flat_map(fn
      {2, {:bytes, sm}} -> PBReader.fields(sm)
      _ -> []
    end)
    |> Enum.flat_map(fn
      {2, {:bytes, metric}} -> PBReader.fields(metric)
      _ -> []
    end)
    |> Enum.flat_map(fn
      # Sum (field 7) and Gauge (field 5) both wrap data points in field 1.
      {7, {:bytes, sum}} -> PBReader.fields(sum)
      _ -> []
    end)
    |> Enum.flat_map(fn
      {1, {:bytes, point}} -> PBReader.fields(point)
      _ -> []
    end)
    |> Enum.reduce(0, fn
      # `as_int` is field 6 and `sfixed64`, so it arrives as 8 little-endian
      # bytes rather than a varint.
      {6, {:fixed64, <<v::little-signed-64>>}}, acc -> acc + v
      _, acc -> acc
    end)
  end
end
