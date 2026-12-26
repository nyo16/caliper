defmodule Caliper.IntegrationsDataTest do
  use ExUnit.Case, async: false

  import Cachex.Spec, only: [hook: 1]
  import ExUnit.CaptureLog

  @ms :erlang.convert_time_unit(1, :millisecond, :native)

  # Long enough for several polls, so the delta baseline is primed before any
  # test touches a cache.
  @settle 160

  @stats_cache :caliper_data_test_stats_cache
  @plain_cache :caliper_data_test_plain_cache

  defmodule Cache do
    @moduledoc false
    # Stands in for a Nebulex v3 cache. The integration only ever calls
    # `info/2` and `count_all/2` on it, so a real adapter would add nothing
    # beyond a dependency; the command metrics come from telemetry, which the
    # tests emit directly.

    def info(spec, _opts) do
      case Application.get_env(:caliper, :data_test_info) do
        nil -> {:error, :stats_disabled}
        info -> {:ok, Map.fetch!(info, spec)}
      end
    end

    def count_all(_query_spec, _opts) do
      {:ok, Application.get_env(:caliper, :data_test_entries, 0)}
    end
  end

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.Cachex,
      caches: [
        :caliper_data_test_stats_cache,
        :caliper_data_test_plain_cache
      ],
      poll_rate: 40
    )

    integration(Caliper.Integrations.Nebulex,
      caches: [Caliper.IntegrationsDataTest.Cache],
      poll_rate: 40
    )

    integration(Caliper.Integrations.Redix)
  end

  @nebulex_prefix [:caliper, :integrations_data_test, :cache]

  setup do
    start_supervised!(%{
      id: @stats_cache,
      start: {Cachex, :start_link, [@stats_cache, [hooks: [hook(module: Cachex.Stats)]]]}
    })

    # Deliberately started without the statistics hook: this is the shape the
    # poller has to survive.
    start_supervised!(%{
      id: @plain_cache,
      start: {Cachex, :start_link, [@plain_cache, []]}
    })

    Application.put_env(:caliper, :data_test_info, %{
      stats: %{
        hits: 0,
        misses: 0,
        writes: 0,
        updates: 0,
        deletions: 0,
        evictions: 0,
        expirations: 0
      },
      memory: %{used: 0, total: 0}
    })

    Application.put_env(:caliper, :data_test_entries, 0)

    on_exit(fn ->
      Application.delete_env(:caliper, :data_test_info)
      Application.delete_env(:caliper, :data_test_entries)
    end)

    log =
      capture_log(fn ->
        start_supervised!(Reporter)
        Process.sleep(@settle)
      end)

    {:ok, startup_log: log}
  end

  defp scrape, do: Reporter |> Caliper.scrape() |> IO.iodata_to_binary()

  defp lines(prefix) do
    scrape()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, prefix))
  end

  defp value(line) do
    [_, v] = Regex.run(~r/ ([0-9.e+-]+)$/, line)
    if String.contains?(v, "."), do: String.to_float(v), else: String.to_integer(v)
  end

  defp value_of(prefix) do
    assert [line] = lines(prefix)
    value(line)
  end

  # ---------------------------------------------------------------------------
  # Cachex
  # ---------------------------------------------------------------------------

  describe "Cachex" do
    test "statistics become hit, miss and mutation counters" do
      {:ok, true} = Cachex.put(@stats_cache, "a", 1)
      {:ok, true} = Cachex.put(@stats_cache, "b", 2)
      {:ok, 1} = Cachex.get(@stats_cache, "a")
      {:ok, 1} = Cachex.get(@stats_cache, "a")
      {:ok, nil} = Cachex.get(@stats_cache, "missing")
      {:ok, true} = Cachex.del(@stats_cache, "b")

      Process.sleep(@settle)

      labels = ~s(cache="#{@stats_cache}")

      assert value_of(~s(caliper_cachex_lookups_total{#{labels},kind="hit"})) == 2
      assert value_of(~s(caliper_cachex_lookups_total{#{labels},kind="miss"})) == 1
      assert value_of(~s(caliper_cachex_mutations_total{#{labels},kind="write"})) == 2
      assert value_of(~s(caliper_cachex_mutations_total{#{labels},kind="eviction"})) == 1
    end

    test "the call mix is one dense family over the public action set" do
      for _ <- 1..3, do: Cachex.get(@stats_cache, "a")
      {:ok, true} = Cachex.put(@stats_cache, "a", 1)

      Process.sleep(@settle)

      labels = ~s(cache="#{@stats_cache}")

      assert value_of(~s(caliper_cachex_calls_total{#{labels},operation="get"})) == 3
      assert value_of(~s(caliper_cachex_calls_total{#{labels},operation="put"})) == 1

      # The domain is enumerated, so every action has a series whether or not
      # it was ever called, and an unexpected one cannot mint a new series.
      assert value_of(~s(caliper_cachex_calls_total{#{labels},operation="transaction"})) == 0
    end

    test "size and memory are gauges that do not need the statistics hook" do
      {:ok, true} = Cachex.put(@stats_cache, "a", 1)
      {:ok, true} = Cachex.put(@plain_cache, "a", 1)
      {:ok, true} = Cachex.put(@plain_cache, "b", 2)

      Process.sleep(@settle)

      assert value_of(~s(caliper_cachex_entries{cache="#{@stats_cache}"})) == 1
      assert value_of(~s(caliper_cachex_entries{cache="#{@plain_cache}"})) == 2
      assert value_of(~s(caliper_cachex_memory_bytes{cache="#{@plain_cache}"})) > 0
      assert value_of(~s(caliper_cachex_expired_entries{cache="#{@plain_cache}"})) == 0
    end

    test "a cache without the statistics hook degrades instead of crashing", %{
      startup_log: startup_log
    } do
      # Traffic the hook would have counted, against the cache that has none.
      {:ok, true} = Cachex.put(@plain_cache, "a", 1)
      {:ok, 1} = Cachex.get(@plain_cache, "a")
      {:ok, nil} = Cachex.get(@plain_cache, "missing")

      # And traffic against the cache that does, in the same round: one
      # unreadable cache must not take the whole measurement down.
      {:ok, true} = Cachex.put(@stats_cache, "a", 1)
      {:ok, 1} = Cachex.get(@stats_cache, "a")

      Process.sleep(@settle)

      assert value_of(~s(caliper_cachex_lookups_total{cache="#{@stats_cache}",kind="hit")) == 1
      assert value_of(~s(caliper_cachex_lookups_total{cache="#{@plain_cache}",kind="hit")) == 0

      assert value_of(~s(caliper_cachex_mutations_total{cache="#{@plain_cache}",kind="write")) ==
               0

      # The gauges never needed the hook, so they keep reporting for it.
      assert value_of(~s(caliper_cachex_entries{cache="#{@plain_cache}"})) == 1

      # Warned once, at the first poll, naming the fix for the installed major.
      assert startup_log =~ "Caliper cannot read Cachex statistics"
      assert startup_log =~ to_string(@plain_cache)
      assert startup_log =~ "stats_disabled"
      assert startup_log =~ "hooks: [hook(module: Cachex.Stats)]"
      refute startup_log =~ to_string(@stats_cache)

      # Once per cache: later poll rounds log nothing more.
      refute capture_log(fn -> Process.sleep(@settle) end) =~ "Cachex statistics"

      # And the poller is still running, which is the whole point.
      assert value_of(~s(caliper_cachex_entries{cache="#{@stats_cache}"})) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Nebulex
  # ---------------------------------------------------------------------------

  defp command(opts) do
    metadata = %{
      adapter_meta: %{cache: Cache, name: Cache},
      command: Keyword.get(opts, :command, :fetch),
      args: ["user:42:session", "super-secret-value"]
    }

    metadata =
      case Keyword.fetch(opts, :result) do
        {:ok, result} -> Map.put(metadata, :result, result)
        :error -> Map.put(metadata, :result, {:ok, "super-secret-value"})
      end

    :telemetry.execute(
      @nebulex_prefix ++ [:command, :stop],
      %{duration: Keyword.get(opts, :ms, 3) * @ms},
      metadata
    )
  end

  describe "Nebulex" do
    test "one command event feeds the counter and the duration under one series" do
      for _ <- 1..3, do: command(command: :fetch, ms: 4)

      out = scrape()

      labels =
        ~s({cache="Caliper.IntegrationsDataTest.Cache",name="Caliper.IntegrationsDataTest.Cache",command="fetch",status="ok"})

      assert out =~ "caliper_nebulex_commands_total#{labels} 3"

      assert_in_delta value_of("caliper_nebulex_command_duration_milliseconds_sum#{labels}"),
                      12.0,
                      0.01
    end

    test "a returned error is an error on :stop, not an exception" do
      command(command: :fetch, result: {:error, :not_found})

      assert value_of(
               ~s(caliper_nebulex_commands_total{cache="Caliper.IntegrationsDataTest.Cache",name="Caliper.IntegrationsDataTest.Cache",command="fetch",status="error")
             ) == 1

      # `:exception` fires only on a raise, exit or throw, so nothing here.
      assert lines("caliper_nebulex_command_exceptions_total{") == []

      :telemetry.execute(
        @nebulex_prefix ++ [:command, :exception],
        %{duration: @ms},
        %{
          adapter_meta: %{cache: Cache, name: Cache},
          command: :put,
          kind: :error,
          reason: %RuntimeError{message: "boom"},
          stacktrace: []
        }
      )

      assert value_of(
               ~s(caliper_nebulex_command_exceptions_total{cache="Caliper.IntegrationsDataTest.Cache",name="Caliper.IntegrationsDataTest.Cache",command="put",kind="error")
             ) == 1
    end

    test "cache keys and values from :args never reach the scrape" do
      command(command: :put)

      out = scrape()

      refute out =~ "user:42:session"
      refute out =~ "super-secret-value"
    end

    test "statistics are polled as deltas and memory as a gauge" do
      Application.put_env(:caliper, :data_test_info, %{
        stats: %{
          hits: 9,
          misses: 4,
          writes: 5,
          updates: 2,
          deletions: 3,
          evictions: 3,
          expirations: 1
        },
        memory: %{used: 2048, total: 8192}
      })

      Application.put_env(:caliper, :data_test_entries, 7)

      Process.sleep(@settle)

      labels = ~s(cache="Caliper.IntegrationsDataTest.Cache")

      assert value_of(~s(caliper_nebulex_lookups_total{#{labels},kind="hit"})) == 9
      assert value_of(~s(caliper_nebulex_lookups_total{#{labels},kind="miss"})) == 4
      assert value_of(~s(caliper_nebulex_mutations_total{#{labels},kind="write"})) == 5
      assert value_of(~s(caliper_nebulex_mutations_total{#{labels},kind="deletion"})) == 3

      # Evictions already include expirations in v3; they stay separate series
      # precisely so nobody adds them.
      assert value_of(~s(caliper_nebulex_mutations_total{#{labels},kind="eviction"})) == 3
      assert value_of(~s(caliper_nebulex_mutations_total{#{labels},kind="expiration"})) == 1

      assert value_of(~s(caliper_nebulex_entries{#{labels}})) == 7
      assert value_of(~s(caliper_nebulex_memory_bytes{#{labels},kind="used"})) == 2048
      assert value_of(~s(caliper_nebulex_memory_bytes{#{labels},kind="total"})) == 8192
    end

    test "cache starts are counted from the fixed-prefix init event" do
      :telemetry.execute([:nebulex, :cache, :init], %{system_time: System.system_time()}, %{
        cache: Cache,
        name: Cache,
        opts: []
      })

      assert value_of(
               ~s(caliper_nebulex_cache_starts_total{cache="Caliper.IntegrationsDataTest.Cache"})
             ) ==
               1
    end
  end

  # ---------------------------------------------------------------------------
  # Redix
  # ---------------------------------------------------------------------------

  defp pipeline(opts) do
    commands =
      Keyword.get(opts, :commands, [["SET", "user:42:session", "eyJhbGciOiJIUzI1NiJ9.secret"]])

    metadata = %{
      connection: self(),
      connection_name: Keyword.get(opts, :name, :redix_main),
      commands: commands,
      extra_metadata: %{tenant: "acme"}
    }

    metadata =
      case Keyword.fetch(opts, :error) do
        {:ok, reason} -> Map.merge(metadata, %{kind: :error, reason: reason})
        :error -> metadata
      end

    :telemetry.execute(
      [:redix, :pipeline, :stop],
      %{duration: Keyword.get(opts, :ms, 2) * @ms},
      metadata
    )
  end

  describe "Redix" do
    test "a pipeline is tagged by its verb and counted by command, not by event" do
      pipeline(commands: [["GET", "user:42:session"]], ms: 2)

      pipeline(
        commands: [
          ["SET", "user:42:session", "token"],
          ["EXPIRE", "user:42:session", "60"]
        ],
        ms: 4
      )

      labels = ~s({connection="redix_main",command="GET",status="ok"})

      assert value_of("caliper_redix_pipelines_total#{labels}") == 1
      assert value_of("caliper_redix_commands_total#{labels}") == 1

      # The second pipeline carried two commands in one event; the command sum
      # is what gets the batch factor right.
      set_labels = ~s({connection="redix_main",command="SET",status="ok"})
      assert value_of("caliper_redix_pipelines_total#{set_labels}") == 1
      assert value_of("caliper_redix_commands_total#{set_labels}") == 2

      assert_in_delta value_of("caliper_redix_pipeline_duration_milliseconds_sum#{set_labels}"),
                      4.0,
                      0.01
    end

    test "errors arrive on :stop and are told apart by the presence of :kind" do
      pipeline(commands: [["GET", "k"]])
      pipeline(commands: [["GET", "k"]], error: %{__struct__: Redix.Error, message: "LOADING"})

      assert value_of(
               ~s(caliper_redix_pipelines_total{connection="redix_main",command="GET",status="ok")
             ) ==
               1

      assert value_of(
               ~s(caliper_redix_pipelines_total{connection="redix_main",command="GET",status="error")
             ) == 1
    end

    test "lowercase verbs normalize to one series" do
      pipeline(commands: [["get", "k"]])
      pipeline(commands: [["GET", "k"]])

      assert value_of(
               ~s(caliper_redix_pipelines_total{connection="redix_main",command="GET",status="ok")
             ) ==
               2
    end

    test "no Redis key or value reaches the scrape, from any event" do
      pipeline(commands: [["SET", "user:42:session", "eyJhbGciOiJIUzI1NiJ9.secret"]])
      pipeline(commands: [["HSET", "billing:cards:9921", "4111111111111111"]])

      :telemetry.execute([:redix, :disconnection], %{}, %{
        connection: self(),
        connection_name: :redix_main,
        address: "localhost:6379",
        reason: %{__struct__: Redix.ConnectionError, reason: :tcp_closed}
      })

      out = scrape()

      for secret <- [
            "user:42:session",
            "eyJhbGciOiJIUzI1NiJ9.secret",
            "billing:cards:9921",
            "4111111111111111",
            "acme"
          ] do
        refute out =~ secret
      end

      assert out =~ ~s(command="SET")
      assert out =~ ~s(command="HSET")
    end

    test "connection churn is counted, with reconnection as a tag not an event" do
      :telemetry.execute([:redix, :connection], %{}, %{
        connection: self(),
        connection_name: :redix_main,
        address: "localhost:6379",
        reconnection: false
      })

      :telemetry.execute([:redix, :connection], %{}, %{
        connection: self(),
        connection_name: :redix_main,
        address: "localhost:6379",
        reconnection: true
      })

      :telemetry.execute([:redix, :disconnection], %{}, %{
        connection: self(),
        connection_name: :redix_main,
        reason: %{__struct__: Redix.ConnectionError, reason: :tcp_closed}
      })

      assert value_of(
               ~s(caliper_redix_connections_total{connection="redix_main",reconnection="false")
             ) ==
               1

      assert value_of(
               ~s(caliper_redix_connections_total{connection="redix_main",reconnection="true")
             ) ==
               1

      assert value_of(
               ~s(caliper_redix_disconnections_total{connection="redix_main",reason="tcp_closed")
             ) == 1
    end

    test "a failed connection reports whichever address key it carried" do
      :telemetry.execute([:redix, :failed_connection], %{}, %{
        connection: self(),
        connection_name: :redix_main,
        address: "localhost:6379",
        reason: %{__struct__: Redix.ConnectionError, reason: :econnrefused}
      })

      :telemetry.execute([:redix, :failed_connection], %{}, %{
        connection: self(),
        connection_name: :redix_sentinel,
        sentinel_address: "sentinel-1:26379",
        reason: %{__struct__: Redix.ConnectionError, reason: :timeout}
      })

      assert value_of(
               ~s(caliper_redix_failed_connections_total{connection="redix_main",address="localhost:6379",reason="econnrefused")
             ) == 1

      assert value_of(
               ~s(caliper_redix_failed_connections_total{connection="redix_sentinel",address="sentinel-1:26379",reason="timeout")
             ) == 1
    end

    test "cluster redirections and topology refreshes are distinct signals" do
      :telemetry.execute([:redix, :cluster, :redirection], %{}, %{
        cluster: :main_cluster,
        type: :moved,
        slot: 1234,
        target_address: "10.0.0.7:6379"
      })

      :telemetry.execute(
        [:redix, :cluster, :topology_change],
        %{duration: 5 * @ms, node_count: 6},
        %{cluster: :main_cluster, changed: true, nodes: ["a", "b"], node_info: []}
      )

      :telemetry.execute(
        [:redix, :cluster, :topology_change],
        %{duration: 2 * @ms, node_count: 6},
        %{cluster: :main_cluster, changed: false, nodes: ["a", "b"], node_info: []}
      )

      :telemetry.execute([:redix, :cluster, :node_connection_failed], %{}, %{
        cluster: :main_cluster,
        address: "10.0.0.9:6379",
        reason: :nxdomain,
        kind: :parked
      })

      assert value_of(
               ~s(caliper_redix_cluster_redirections_total{cluster="main_cluster",type="moved")
             ) == 1

      assert value_of(
               ~s(caliper_redix_cluster_topology_refreshes_total{cluster="main_cluster",changed="true")
             ) == 1

      assert value_of(
               ~s(caliper_redix_cluster_topology_refreshes_total{cluster="main_cluster",changed="false")
             ) == 1

      assert value_of(~s(caliper_redix_cluster_nodes{cluster="main_cluster"})) == 6

      assert value_of(
               ~s(caliper_redix_cluster_node_failures_total{cluster="main_cluster",address="10.0.0.9:6379",kind="parked")
             ) == 1
    end
  end
end
