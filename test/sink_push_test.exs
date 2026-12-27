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

  # The number of metrics a payload carries, read off the wire rather than
  # inferred, so the assertion cannot drift with the encoder.
  defp metric_count(payload), do: point_count(payload)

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

      # Small enough to force a split. Now that the envelope is measured
      # rather than assumed, the budget is nearly the whole limit, so this
      # has to be genuinely small.
      cap = 400
      start_sink(max_payload_bytes: cap)
      :ok = flush()

      payloads = Recorder.sent()
      assert length(payloads) > 1

      # Each part is a complete ExportMetricsServiceRequest: it carries a
      # resource_metrics (field 1) that a consumer can decode without the
      # others. That is the whole point of splitting at metric boundaries.
      for payload <- payloads do
        assert [{1, {:bytes, _}} | _] = PBReader.fields(payload)
        assert point_count(payload) > 0

        # The limit itself, which nothing previously checked: a splitter that
        # produced decodable parts still over the broker's cap would have
        # passed every earlier assertion here.
        #
        # One documented exception: a single metric larger than the budget is
        # sent alone and over the limit, because splitting a metric's data
        # points is the encoder's job, and a broker rejecting one oversized
        # metric is a clearer failure than dropping it here silently.
        assert byte_size(payload) <= cap or metric_count(payload) == 1,
               "a chunk of #{metric_count(payload)} metrics exceeded the limit: " <>
                 "#{byte_size(payload)} bytes"
      end
    end

    # The budget is the transport's limit *less the envelope*, measured rather
    # than assumed. A reporter whose resource attributes are larger than the
    # old fixed 4 KB allowance would otherwise be given a budget bigger than
    # the space available, and every message would be rejected forever.
    test "a large resource shrinks the budget rather than overflowing the limit" do
      emit(3)

      start_sink(
        max_payload_bytes: 6_000,
        resource: %{"big" => String.duplicate("a", 5_000)}
      )

      :ok = flush()

      payloads = Recorder.sent()
      refute payloads == []

      for payload <- payloads do
        assert byte_size(payload) <= 6_000,
               "resource overhead was not deducted: #{byte_size(payload)} bytes"
      end
    end

    test "chunk/2 keeps every metric and never emits an empty chunk" do
      metrics = for n <- 1..20, do: :binary.copy("x", n * 10)

      chunks = Push.chunk(metrics, 100)

      assert Enum.concat(chunks) == metrics
      refute Enum.any?(chunks, &(&1 == []))
    end

    # The branch that *packs* several metrics into one chunk had no coverage
    # at all: every earlier case used a budget small enough that each metric
    # landed alone, so a chunker that never packed would have passed.
    test "chunk/2 packs as many metrics as fit and no more" do
      metrics = for _ <- 1..10, do: :binary.copy("x", 30)

      # Exactly three per chunk: a fourth would be 120 > 100.
      chunks = Push.chunk(metrics, 100)

      assert Enum.map(chunks, &length/1) == [3, 3, 3, 1]
      assert Enum.concat(chunks) == metrics

      for chunk <- chunks do
        assert IO.iodata_length(chunk) <= 100
      end
    end

    test "chunk/2 puts everything in one chunk when it all fits" do
      metrics = for _ <- 1..5, do: :binary.copy("x", 10)

      assert [^metrics] = Push.chunk(metrics, 10_000)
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

        def start, do: Agent.start_link(fn -> %{up: false, sent: 0} end, name: __MODULE__)
        def allow, do: Agent.update(__MODULE__, &%{&1 | up: true})
        def sent, do: Agent.get(__MODULE__, & &1.sent)

        @impl true
        def init(_opts) do
          if Agent.get(__MODULE__, & &1.up), do: {:ok, %{}}, else: {:error, :econnrefused}
        end

        @impl true
        def target(_), do: "flaky"

        @impl true
        def send(_payload, _state) do
          Agent.update(__MODULE__, &%{&1 | sent: &1.sent + 1})
          :ok
        end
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

      # `flush` replies `:ok` whether or not anything was sent, so asserting
      # on it proves nothing. What proves the retry is a payload arriving
      # after the transport starts accepting.
      assert Flaky.sent() == 0

      Flaky.allow()
      assert :ok = Push.flush(Reporter, Flaky)

      assert Flaky.sent() > 0, "the sink never retried the transport after it recovered"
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
