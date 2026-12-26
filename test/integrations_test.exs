defmodule Caliper.IntegrationsTest do
  use ExUnit.Case, async: false

  @ms :erlang.convert_time_unit(1, :millisecond, :native)

  defmodule Endpoint do
    @moduledoc false
    def init(opts), do: opts
    def call(conn, _opts), do: conn
  end

  defmodule Router do
    @moduledoc false
    use Phoenix.Router, helpers: false

    get("/users/:id", Endpoint, :show)
    get("/health", Endpoint, :index)
  end

  defmodule Repo do
    @moduledoc false
  end

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    # An integration is only declared when its dependency is present; `requires:`
    # then raises at boot if it ever goes missing, instead of silently dropping
    # the metrics the way a `Code.ensure_loaded?` wrapper would.
    integration(Caliper.Integrations.Beam, poll_rate: 40)

    if Code.ensure_loaded?(Plug) do
      integration(Caliper.Integrations.Plug, duration_unit: :millisecond)
    end

    if Code.ensure_loaded?(Ecto) do
      integration(Caliper.Integrations.Ecto, repos: [Caliper.IntegrationsTest.Repo])
    end

    if Code.ensure_loaded?(Oban) do
      integration(Caliper.Integrations.Oban)
    end

    if Code.ensure_loaded?(Phoenix.LiveView) do
      integration(Caliper.Integrations.PhoenixLiveView)
    end
  end

  setup do
    start_supervised!(Reporter)
    :ok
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

  # ---------------------------------------------------------------------------
  # HTTP
  # ---------------------------------------------------------------------------

  defp request(opts \\ []) do
    path = Keyword.get(opts, :path, "/users/1")

    conn =
      :get
      |> Plug.Test.conn(path)
      |> Plug.Conn.put_private(:phoenix_router, Keyword.get(opts, :router, Router))
      |> Map.merge(%{
        status: Keyword.get(opts, :status, 200),
        resp_body: Keyword.get(opts, :body, "hello")
      })

    :telemetry.execute(
      [:phoenix, :endpoint, :stop],
      %{duration: Keyword.get(opts, :ms, 7) * @ms},
      %{conn: conn, options: []}
    )
  end

  describe "Plug" do
    setup do
      # Phoenix's own logger handler formats these events for the console;
      # the synthetic connections below are not worth the noise.
      for phase <- [:start, :stop],
          do: :telemetry.detach({Phoenix.Logger, [:phoenix, :endpoint, phase]})

      :ok
    end

    test "one event feeds requests, duration and response size under one route template" do
      for _ <- 1..3, do: request(path: "/users/42", ms: 7, body: "hello")

      out = scrape()

      assert out =~
               ~s(caliper_http_requests_total{method="GET",status="200",route="/users/:id"} 3)

      assert out =~
               ~s(caliper_http_response_size_bytes_total{method="GET",status="200",route="/users/:id"} 15)

      [count] =
        lines(
          ~s(caliper_http_duration_milliseconds_count{method="GET",status="200",route="/users/:id")
        )

      assert value(count) == 3
    end

    test "durations are converted at export, not at ingest" do
      for _ <- 1..3, do: request(ms: 7)

      [sum] = lines(~s(caliper_http_duration_milliseconds_sum{))
      assert_in_delta value(sum), 21.0, 0.01
    end

    test "the route is resolved once per request and memoized per path" do
      before = Caliper.Integrations.Plug.route_cache_size()

      for _ <- 1..10, do: request(path: "/users/7")

      # Ten requests, three metrics each: prom_ex would have run the router
      # match thirty times.
      assert Caliper.Integrations.Plug.route_cache_size() - before == 1

      for _ <- 1..5, do: request(path: "/health")
      assert Caliper.Integrations.Plug.route_cache_size() - before == 2
    end

    test "unmatched paths collapse to one series and are never cached" do
      before = Caliper.Integrations.Plug.route_cache_size()

      request(path: "/nope/1", status: 404)
      request(path: "/nope/2", status: 404)

      assert Caliper.Integrations.Plug.route_cache_size() == before

      assert [line] =
               lines(~s(caliper_http_requests_total{method="GET",status="404",route="unmatched"))

      assert value(line) == 2
    end

    test "exceptions are counted by kind and reason class" do
      :telemetry.execute([:phoenix, :endpoint, :exception], %{duration: @ms}, %{
        kind: :error,
        reason: %RuntimeError{message: "boom"},
        stacktrace: []
      })

      assert [line] = lines(~s(caliper_http_exceptions_total{kind="error",reason="RuntimeError"))
      assert value(line) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Ecto
  # ---------------------------------------------------------------------------

  defp query(opts \\ []) do
    :telemetry.execute(
      [:caliper, :integrations_test, :repo, :query],
      %{
        query_time: 3 * @ms,
        queue_time: 1 * @ms,
        decode_time: 1 * @ms,
        idle_time: 2 * @ms,
        total_time: 5 * @ms
      },
      %{
        repo: Repo,
        source: Keyword.get(opts, :source, "users"),
        result: {:ok, %{command: Keyword.get(opts, :command, :select), num_rows: 1}},
        query: "SELECT 1"
      }
    )
  end

  describe "Ecto" do
    test "every query timing lands under one repo/source/command series" do
      for _ <- 1..2, do: query()

      out = scrape()
      labels = ~s({repo="Caliper.IntegrationsTest.Repo",source="users",command="select"})

      assert out =~ "caliper_ecto_queries_total#{labels} 2"

      for metric <- ~w(query_duration queue_duration decode_duration idle_duration total_duration) do
        [count] = lines("caliper_ecto_#{metric}_milliseconds_count#{labels}")
        assert value(count) == 2, "#{metric} did not record both queries"
      end

      [total] = lines("caliper_ecto_total_duration_milliseconds_sum#{labels}")
      assert_in_delta value(total), 10.0, 0.01
    end

    test "migration queries are dropped before any work is done" do
      query(source: "schema_migrations", command: :select)
      query(source: "users")

      assert lines(
               ~s(caliper_ecto_queries_total{repo="Caliper.IntegrationsTest.Repo",source="schema_migrations")
             ) ==
               []

      assert [_] =
               lines(
                 ~s(caliper_ecto_queries_total{repo="Caliper.IntegrationsTest.Repo",source="users")
               )
    end
  end

  # ---------------------------------------------------------------------------
  # Oban
  # ---------------------------------------------------------------------------

  describe "Oban" do
    test "finished jobs carry queue, worker and state" do
      :telemetry.execute(
        [:oban, :job, :stop],
        %{duration: 12 * @ms, queue_time: 30 * @ms},
        %{job: %{queue: "default", worker: "MyApp.Mailer"}, state: :success}
      )

      out = scrape()
      labels = ~s({queue="default",worker="MyApp.Mailer",state="success"})

      assert out =~ "caliper_oban_jobs_total#{labels} 1"

      [duration] = lines("caliper_oban_job_duration_milliseconds_sum#{labels}")
      assert_in_delta value(duration), 12.0, 0.01

      [queue_time] = lines("caliper_oban_job_queue_time_milliseconds_sum#{labels}")
      assert_in_delta value(queue_time), 30.0, 0.01
    end

    test "failures are a separate family tagged by kind" do
      :telemetry.execute(
        [:oban, :job, :exception],
        %{duration: 5 * @ms, queue_time: @ms},
        %{
          job: %{queue: "default", worker: "MyApp.Mailer"},
          state: :failure,
          kind: :error,
          reason: %RuntimeError{message: "boom"}
        }
      )

      assert [line] =
               lines(
                 ~s(caliper_oban_job_exceptions_total{queue="default",worker="MyApp.Mailer",state="failure",kind="error")
               )

      assert value(line) == 1
      assert lines("caliper_oban_jobs_total{") == []
    end

    test "inserts are counted from the engine event" do
      :telemetry.execute([:oban, :engine, :insert_job, :stop], %{duration: @ms}, %{
        job: %{queue: "default", worker: "MyApp.Mailer"},
        engine: Oban.Engines.Basic
      })

      assert [line] = lines(~s(caliper_oban_jobs_inserted_total{queue="default"))
      assert value(line) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # LiveView
  # ---------------------------------------------------------------------------

  describe "PhoenixLiveView" do
    setup do
      # LiveView's own logger handler expects a real view module behind the
      # socket; these events are synthetic.
      for stage <- [:mount, :handle_params, :handle_event], phase <- [:start, :stop] do
        :telemetry.detach({Phoenix.LiveView.Logger, [:phoenix, :live_view, stage, phase]})
      end

      :ok
    end

    test "mounts and client events are tagged by view and event name" do
      socket = %{view: Caliper.IntegrationsTest.DemoLive}

      :telemetry.execute([:phoenix, :live_view, :mount, :stop], %{duration: 4 * @ms}, %{
        socket: socket,
        params: %{},
        session: %{}
      })

      :telemetry.execute([:phoenix, :live_view, :handle_event, :stop], %{duration: 2 * @ms}, %{
        socket: socket,
        event: "save",
        params: %{}
      })

      out = scrape()

      assert out =~ ~s(caliper_live_view_mounts_total{view="Caliper.IntegrationsTest.DemoLive"} 1)

      assert out =~
               ~s(caliper_live_view_events_total{view="Caliper.IntegrationsTest.DemoLive",event="save"} 1)

      [duration] =
        lines(
          ~s(caliper_live_view_event_duration_milliseconds_sum{view="Caliper.IntegrationsTest.DemoLive",event="save")
        )

      assert_in_delta value(duration), 2.0, 0.01
    end
  end

  # ---------------------------------------------------------------------------
  # BEAM
  # ---------------------------------------------------------------------------

  describe "Beam" do
    setup do
      # The delta-based measurements report nothing until they have a baseline,
      # and scheduler wall time needs a poll to arm the VM flag before that.
      Process.sleep(220)
      :ok
    end

    test "the memory gauge is one dense family covering every allocation category" do
      memory = lines("caliper_beam_memory_bytes{")

      for kind <- ~w(total processes system atom binary code ets) do
        assert Enum.any?(memory, &String.contains?(&1, ~s(kind="#{kind}"))),
               "missing memory kind #{kind}"
      end

      assert value(Enum.find(memory, &String.contains?(&1, ~s(kind="total")))) > 0

      # Enumerated domains are materialized up front: nine categories plus the
      # overflow slot, allocated once, never resolved through ETS.
      assert Caliper.series_counts(Reporter)["caliper_beam_memory_bytes"] == 10
    end

    test "resource counts and limits are reported for every kind" do
      counts = lines("caliper_beam_resources_live{")
      limits = lines("caliper_beam_resources_limit{")

      for kind <- ~w(process port atom ets) do
        assert [count] = Enum.filter(counts, &String.contains?(&1, ~s(kind="#{kind}")))
        assert [limit] = Enum.filter(limits, &String.contains?(&1, ~s(kind="#{kind}")))
        assert value(count) > 0
        assert value(limit) >= value(count)
      end
    end

    test "run queue lengths are split into cpu and io" do
      queues = lines("caliper_beam_run_queue_length{")

      for kind <- ~w(total cpu io) do
        assert [line] = Enum.filter(queues, &String.contains?(&1, ~s(kind="#{kind}")))
        assert value(line) >= 0
      end
    end

    test "scheduler utilization is a ratio in 0..1" do
      utilization = lines("caliper_beam_scheduler_utilization_ratio{")

      assert Enum.any?(utilization, &String.contains?(&1, ~s(type="normal"))),
             "no normal scheduler utilization was reported"

      for line <- utilization do
        ratio = value(line)
        assert ratio >= 0.0 and ratio <= 1.0, "utilization out of range: #{line}"
      end
    end

    test "gc counters accumulate deltas and uptime grows" do
      # Force collections so the delta is non-zero on the next poll.
      for _ <- 1..50, do: :erlang.garbage_collect()
      Process.sleep(100)

      assert [gcs] = lines("caliper_beam_garbage_collections_total")
      assert value(gcs) > 0

      assert [reclaimed] = lines("caliper_beam_memory_reclaimed_bytes_total")
      assert value(reclaimed) > 0

      assert [uptime] = lines("caliper_beam_uptime_seconds")
      assert value(uptime) > 0
    end
  end

  # ---------------------------------------------------------------------------
  # Exposition
  # ---------------------------------------------------------------------------

  describe "exposition" do
    test "every declared metric documents itself" do
      undocumented =
        scrape()
        |> String.split("\n")
        |> Enum.filter(fn line ->
          String.starts_with?(line, "# HELP ") and
            case String.split(line, " ", parts: 4) do
              [_, _, _name, doc] -> String.trim(doc) == ""
              _ -> true
            end
        end)

      assert undocumented == []
    end

    test "no metric family is declared twice" do
      request()
      query()

      names =
        scrape()
        |> then(&Regex.scan(~r/^# TYPE (\S+) /m, &1))
        |> Enum.map(&Enum.at(&1, 1))

      assert names == Enum.uniq(names)
    end
  end
end
