defmodule Caliper.Sink.StatsDTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Caliper.Sink.StatsD
  alias Caliper.Test.Fixtures.Reporter

  setup do
    start_supervised!(Reporter)
    {:ok, socket} = :gen_udp.open(0, [:binary, active: true, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(socket)

    start_supervised!(
      {StatsD, reporter: Reporter, port: port, host: "127.0.0.1", export_interval: 3_600_000}
    )

    on_exit(fn -> :gen_udp.close(socket) end)
    %{socket: socket}
  end

  # Closing a Unix datagram socket leaves its path on disk, and
  # `System.unique_integer/1` restarts at 1 with the VM — so a bare counter
  # collides with the previous run's leftovers and binding fails with
  # `:eaddrinuse`. Unlink first, and remove it afterwards.
  defp socket_path(prefix) do
    path =
      Path.join(
        System.tmp_dir!(),
        "#{prefix}-#{System.unique_integer([:positive])}-#{:erlang.phash2(make_ref())}"
      )

    _ = File.rm(path)
    on_exit(fn -> File.rm(path) end)
    path
  end

  defp received do
    receive do
      {:udp, _socket, _ip, _port, data} -> data
    after
      1_000 -> flunk("no datagram received")
    end
  end

  defmodule Absent do
    @moduledoc false
    use Caliper, otp_app: :caliper

    counter(:signups, doc: "Signups", tags: [plan: ~w(free pro)])
  end

  describe "a unix datagram daemon" do
    test "receives the same lines a UDP daemon would" do
      path = socket_path("caliper-sock")
      {:ok, server} = :gen_udp.open(0, [:binary, :local, active: true, ifaddr: {:local, path}])
      on_exit(fn -> :gen_udp.close(server) end)

      start_supervised!(Absent)

      start_supervised!(
        {StatsD, reporter: Absent, socket_path: path, export_interval: 3_600_000},
        id: :unix_statsd
      )

      Caliper.inc(Absent, :signups, plan: "pro")
      StatsD.flush(Absent)

      assert_receive {:udp, ^server, _addr, _port, data}, 1_000
      assert data =~ "caliper.signups.pro:1|c"
    end
  end

  describe "an unreachable daemon" do
    # One flush is many datagrams. Logging per datagram turns a single missing
    # daemon into dozens of identical warnings every interval — and, with
    # `Caliper.Integrations.Logger` attached, into a warning rate that looks
    # like an application fault.
    test "is reported once per flush run, not once per packet" do
      path = Path.join(System.tmp_dir!(), "caliper-absent-#{System.unique_integer([:positive])}")

      # Its own reporter: a sink is registered per reporter, so a second
      # StatsD sink for the fixture would collide with the one `setup` starts.
      start_supervised!(Absent)

      # A distinct child id: `setup` already started a `StatsD` child, and
      # ExUnit's supervisor keys children by the spec's id, not by its name.
      start_supervised!(
        {
          StatsD,
          # Small enough that the metrics span several datagrams.
          reporter: Absent, socket_path: path, export_interval: 3_600_000, mtu: 128
        },
        id: :absent_statsd
      )

      for plan <- ~w(free pro), _ <- 1..40, do: Caliper.inc(Absent, :signups, plan: plan)

      log =
        capture_log(fn ->
          for _ <- 1..4, do: StatsD.flush(Absent)
        end)

      occurrences = length(String.split(log, "Caliper StatsD")) - 1

      assert occurrences == 1,
             "expected one warning across four failed flushes, got #{occurrences}:\n#{log}"
    end
  end

  defp emit(ms) do
    native = :erlang.convert_time_unit(ms, :millisecond, :native)

    :telemetry.execute([:demo, :http, :stop], %{duration: native, resp_bytes: 64}, %{
      method: "GET",
      conn: %{status: 200}
    })
  end

  test "counters are sent as deltas, not as the cumulative value" do
    Caliper.inc(Reporter, :signups, plan: "pro")
    StatsD.flush(Reporter)
    first = received()

    assert first =~ "caliper.signups.pro:1|c"

    Caliper.inc(Reporter, :signups, plan: "pro")
    Caliper.inc(Reporter, :signups, plan: "pro")
    StatsD.flush(Reporter)
    second = received()

    assert second =~ "caliper.signups.pro:2|c",
           "the second flush must carry the delta, got: #{second}"
  end

  test "an unchanged counter sends nothing on the next flush" do
    Caliper.inc(Reporter, :signups, plan: "pro")
    StatsD.flush(Reporter)
    _ = received()

    # Gauges are resent every flush by definition; counters must not be.
    refute StatsD.flush(Reporter) |> Enum.join() =~ "|c"
  end

  test "gauges are sent at their current value every flush" do
    Caliper.set(Reporter, :temperature, 21)
    StatsD.flush(Reporter)
    assert received() =~ "caliper.temperature:21.0|g"

    StatsD.flush(Reporter)
    assert received() =~ "caliper.temperature:21.0|g"
  end

  test "DogStatsD formatting uses a tag suffix instead of folding tags into the name" do
    Caliper.inc(Reporter, :signups, plan: "pro")

    state = %{
      reporter: Reporter,
      formatter: :datadog,
      mtu: 1432,
      prefix: "",
      prev: %{}
    }

    {packets, _pending, _state} = StatsD.build(state)

    [packet] =
      packets
      |> Enum.map(&elem(&1, 0))
      |> Enum.filter(&String.contains?(&1, "signups"))

    assert packet =~ "caliper.signups:1|c|#plan:pro"
    refute packet =~ "caliper.signups.pro"
  end

  test "histogram buckets are replayed with a sample rate" do
    for _ <- 1..4, do: emit(10)
    StatsD.flush(Reporter)
    data = received()

    lines =
      data
      |> String.split("\n", trim: true)
      |> Enum.filter(&String.contains?(&1, "demo.duration"))

    assert lines != [], "expected histogram lines, got: #{data}"

    assert Enum.all?(lines, &String.contains?(&1, "|h|@")),
           "every bucket line carries a sample rate"
  end

  test "packets never exceed the MTU" do
    for i <- 1..50 do
      :telemetry.execute([:demo, :cache], %{}, %{
        result: if(rem(i, 2) == 0, do: "hit", else: "miss")
      })
    end

    for ms <- 1..60, do: emit(ms)

    packets = StatsD.flush(Reporter)

    assert packets != []
    assert Enum.all?(packets, &(byte_size(&1) <= 1432))
  end

  test "lines pack greedily into the fewest datagrams" do
    lines = for i <- 1..10, do: {{i, {}}, ["m#{i}:1|c\n"]}

    assert [{one, keys}] = StatsD.pack(lines, %{mtu: 1432})
    assert String.split(one, "\n", trim: true) |> length() == 10

    # Every series in the packet is accounted for, so delivery can be
    # committed per packet rather than per flush.
    assert length(keys) == 10

    assert length(StatsD.pack(lines, %{mtu: 16})) > 1
  end

  test "increments in a rejected packet survive to the next flush" do
    # A Unix datagram socket fails locally when the path has no listener, so
    # rejection is observable without faking a transport. Binding the same
    # path afterwards lets the daemon "come back" and shows what it receives.
    path = socket_path("caliper-gap")

    start_supervised!(Absent)

    start_supervised!(
      {StatsD, reporter: Absent, socket_path: path, export_interval: 3_600_000},
      id: :gap_statsd
    )

    # Two increments that the daemon never receives.
    Caliper.inc(Absent, :signups, plan: "pro")
    Caliper.inc(Absent, :signups, plan: "pro")
    assert capture_log(fn -> StatsD.flush(Absent) end) =~ "failed"

    # The daemon comes back, and one more increment arrives.
    {:ok, server} = :gen_udp.open(0, [:binary, :local, active: true, ifaddr: {:local, path}])
    on_exit(fn -> :gen_udp.close(server) end)

    Caliper.inc(Absent, :signups, plan: "pro")
    capture_log(fn -> StatsD.flush(Absent) end)

    assert_receive {:udp, ^server, _addr, _port, data}, 1_000

    # 3, not 1: the checkpoint never advanced past the rejected packet, so the
    # window widened instead of losing the two increments inside it.
    assert data =~ "caliper.signups.pro:3|c"
  end
end
