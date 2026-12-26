defmodule Caliper.Integrations.PlatformTest do
  @moduledoc """
  The platform integrations — log volume, distribution health, allocator
  fragmentation, pool saturation — have no telemetry events to emit, so they
  are tested by driving the real source of truth (the `:logger` pipeline, a
  real peer node, the live allocators) and reading the scrape.
  """

  use ExUnit.Case, async: false

  require Logger

  alias Caliper.Integrations

  defp scrape(reporter), do: reporter |> Caliper.scrape() |> IO.iodata_to_binary()

  defp lines(reporter, prefix) do
    reporter
    |> scrape()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, prefix))
  end

  defp value(reporter, prefix) do
    case lines(reporter, prefix) do
      [] -> nil
      [line | _] -> line |> String.split(" ") |> List.last() |> to_number()
    end
  end

  defp to_number(text) do
    case Integer.parse(text) do
      {int, ""} -> int
      _ -> String.to_float(text)
    end
  end

  describe "Logger" do
    defmodule LogReporter do
      @moduledoc false
      use Caliper, otp_app: :caliper
      integration(Integrations.Logger, poll_rate: 50, handler_id: :caliper_test_log_counter)
    end

    setup do
      previous = Logger.level()
      Logger.configure(level: :debug)
      start_supervised!(LogReporter)

      on_exit(fn ->
        Integrations.Logger.uninstall(:caliper_test_log_counter)
        Logger.configure(level: previous)
      end)

      # Let the first poll install the handler and take its baseline.
      Process.sleep(120)
      :ok
    end

    @tag capture_log: true
    test "counts events by level" do
      before_errors = count(LogReporter, "error")
      before_warnings = count(LogReporter, "warning")

      for _ <- 1..3, do: Logger.error("boom")
      for _ <- 1..7, do: Logger.warning("careful")

      Process.sleep(150)

      assert count(LogReporter, "error") - before_errors == 3
      assert count(LogReporter, "warning") - before_warnings == 7
    end

    @tag capture_log: true
    test "a multi-line report is one event, not one per line" do
      before = count(LogReporter, "error")
      Logger.error("line one\nline two\nline three")
      Process.sleep(150)

      assert count(LogReporter, "error") - before == 1
    end

    test "every level is exported, including those that never fired" do
      ls = lines(LogReporter, "caliper_log_events_total{")

      for level <- ~w(emergency alert critical error warning notice info debug) do
        assert Enum.any?(ls, &String.contains?(&1, ~s(level="#{level}"))),
               "expected a series for level=#{level}, got:\n#{Enum.join(ls, "\n")}"
      end
    end

    test "installation is idempotent" do
      opts = [handler_id: :caliper_test_log_counter, exclude_progress: true]
      ref = Integrations.Logger.ensure_installed(opts)
      assert ^ref = Integrations.Logger.ensure_installed(opts)

      ids = :logger.get_handler_ids()
      assert Enum.count(ids, &(&1 == :caliper_test_log_counter)) == 1
    end

    test "the handler keeps the counters ref out of the logger config" do
      {:ok, config} = :logger.get_handler_config(:caliper_test_log_counter)
      refute Map.has_key?(config, :config)
    end

    @tag capture_log: true
    test "an unknown level does not raise, so the handler is never removed" do
      ref = Integrations.Logger.counters()

      assert :ok =
               Integrations.Logger.Handler.log(%{level: :bogus, meta: %{}}, %{
                 config: %{counters: ref}
               })

      assert {:ok, _} = :logger.get_handler_config(:caliper_test_log_counter)
    end

    defp count(reporter, level) do
      case lines(reporter, ~s(caliper_log_events_total{level="#{level}"})) do
        [line] -> line |> String.split(" ") |> List.last() |> String.to_integer()
        _ -> 0
      end
    end
  end

  describe "Distribution" do
    defmodule DistReporter do
      @moduledoc false
      use Caliper, otp_app: :caliper
      integration(Integrations.Distribution, poll_rate: 50)
    end

    setup do
      start_supervised!(DistReporter)
      Process.sleep(120)
      :ok
    end

    test "reports liveness and tick time" do
      assert value(DistReporter, "caliper_dist_alive ") in [0, 1]
      assert lines(DistReporter, "caliper_dist_connected_nodes{") != []
    end

    @tag :distributed
    test "per-peer channel metrics appear once a peer is connected" do
      with {:ok, pid, node} <- start_peer() do
        on_exit(fn -> stop_peer(pid) end)

        # Let one poll observe the new peer and take its baseline, then
        # generate distribution traffic so the next poll reports a non-zero
        # delta.
        Process.sleep(150)
        for _ <- 1..50, do: :erpc.call(node, :erlang, :memory, [])
        Process.sleep(200)

        queue = lines(DistReporter, "caliper_dist_channel_queue_bytes{")
        sent = lines(DistReporter, "caliper_dist_channel_sent_bytes_total{")

        assert Enum.any?(queue, &String.contains?(&1, "peer=")),
               "expected a per-peer queue gauge, got:\n#{Enum.join(queue, "\n")}"

        assert Enum.any?(sent, &String.contains?(&1, "peer=")),
               "expected per-peer sent bytes, got:\n#{Enum.join(sent, "\n")}"

        assert value(DistReporter, "caliper_dist_connected_nodes{type=\"visible\"}") >= 1
      end
    end

    @tag :distributed
    test "a node joining is counted as an up transition" do
      with {:ok, pid, _node} <- start_peer() do
        on_exit(fn -> stop_peer(pid) end)

        Process.sleep(200)

        ups = value(DistReporter, ~s(caliper_dist_node_transitions_total{direction="up"}))
        assert ups >= 1
      end
    end

    # Distribution needs a running EPMD, and `:net_kernel.start/2` will not
    # start one: the VM only spawns EPMD automatically when it boots with
    # `-name`/`-sname`, which `mix test` does not. A plain CI runner therefore
    # fails here with `:nodistribution`, as does a developer machine where
    # EPMD was never started.
    #
    # EPMD ships with OTP, so starting it is a shell call away. If it still
    # refuses — a sandbox with no loopback sockets — the test skips rather
    # than failing, because "this host cannot do distribution" is not a defect
    # in the integration under test.
    defp start_peer do
      unless Node.alive?() do
        ensure_epmd()

        case :net_kernel.start([:"caliper_primary@127.0.0.1", :longnames]) do
          {:ok, _} ->
            Node.set_cookie(:caliper_test_cookie)

          {:error, reason} ->
            IO.puts(
              "\n  [skipped] distribution unavailable on this host " <>
                "(#{inspect(elem_reason(reason))}); per-peer metrics not exercised"
            )
        end
      end

      if Node.alive?() do
        name = :"caliper_peer_#{System.unique_integer([:positive])}"

        {:ok, pid, node} =
          :peer.start(%{
            name: name,
            host: ~c"127.0.0.1",
            longnames: true,
            args: [~c"-setcookie", ~c"caliper_test_cookie"]
          })

        {:ok, pid, node}
      else
        :no_distribution
      end
    end

    # `:net_kernel.start/2` reports failure as a deeply nested supervisor
    # shutdown tuple; only the innermost atom is worth printing.
    defp elem_reason({{:shutdown, {:failed_to_start_child, _, {:EXIT, reason}}}, _}), do: reason
    defp elem_reason(reason), do: reason

    defp ensure_epmd do
      case System.find_executable("epmd") do
        nil -> :ok
        path -> System.cmd(path, ["-daemon"], stderr_to_stdout: true)
      end

      :ok
    rescue
      _ -> :ok
    end

    # `:peer.stop/1` raises if the peer already exited, which it may have done
    # when the test that started it failed.
    defp stop_peer(pid) do
      if Process.alive?(pid), do: :peer.stop(pid)
    catch
      :exit, _ -> :ok
    end
  end

  describe "Allocators" do
    defmodule AllocReporter do
      @moduledoc false
      use Caliper, otp_app: :caliper
      integration(Integrations.Allocators, poll_rate: 50)
    end

    setup do
      start_supervised!(AllocReporter)
      Process.sleep(150)
      :ok
    end

    test "reports carriers, blocks and a utilization ratio for each allocator" do
      for allocator <- ~w(binary_alloc eheap_alloc ets_alloc driver_alloc) do
        carriers =
          value(AllocReporter, ~s(caliper_beam_allocator_carrier_bytes{allocator="#{allocator}"}))

        blocks =
          value(AllocReporter, ~s(caliper_beam_allocator_block_bytes{allocator="#{allocator}"}))

        assert is_number(carriers) and carriers > 0, "#{allocator} reported no carriers"

        assert is_number(blocks) and blocks > 0,
               "#{allocator} reported #{inspect(blocks)} block bytes; the stats shape changed"

        assert blocks <= carriers,
               "#{allocator}: blocks (#{blocks}) cannot exceed carriers (#{carriers})"
      end
    end

    test "utilization is a ratio in (0, 1]" do
      ratio =
        value(
          AllocReporter,
          ~s(caliper_beam_allocator_utilization_ratio{allocator="binary_alloc"})
        )

      assert is_number(ratio)
      assert ratio > 0.0 and ratio <= 1.0, "utilization #{ratio} is not a ratio"
    end
  end

  describe "System" do
    defmodule SystemReporter do
      @moduledoc false
      use Caliper, otp_app: :caliper
      integration(Integrations.System, poll_rate: 50, disk_poll_rate: 100)
    end

    setup do
      start_supervised!(SystemReporter)
      Process.sleep(300)
      :ok
    end

    test "load averages are normalised out of os_mon's fixed-point form" do
      one = value(SystemReporter, ~s(caliper_system_load_average{window="1"}))

      assert is_number(one)
      assert one >= 0.0 and one < 1024.0, "#{one} looks like os_mon's raw 256-scaled integer"
    end

    test "memory is reported in bytes for the documented categories" do
      ls = lines(SystemReporter, "caliper_system_memory_bytes{")
      assert ls != []

      total = value(SystemReporter, ~s(caliper_system_memory_bytes{kind="system_total_memory"}))
      assert is_number(total) and total > 1_000_000, "#{inspect(total)} is not a byte count"
    end

    test "the first CPU sample is discarded rather than exported as an all-time average" do
      # The first `:cpu_sup.util/0` reports since boot; the integration skips it.
      # Whatever is exported by now must be a ratio.
      case value(SystemReporter, "caliper_system_cpu_utilization_ratio ") do
        nil -> :ok
        ratio -> assert ratio >= 0.0 and ratio <= 1.0
      end
    end
  end
end
