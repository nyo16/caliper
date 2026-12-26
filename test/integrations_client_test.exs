defmodule Caliper.IntegrationsClientTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  @ms :erlang.convert_time_unit(1, :millisecond, :native)

  defmodule Mailer do
    @moduledoc false
  end

  defmodule PooledFinch do
    @moduledoc false
  end

  defmodule BareFinch do
    @moduledoc false
  end

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.Finch,
      instances: [{Caliper.IntegrationsClientTest.PooledFinch, ["http://localhost:4321"]}],
      poll_rate: 25
    )

    integration(Caliper.Integrations.Tesla)

    integration(Caliper.Integrations.Swoosh,
      adapters: %{Caliper.IntegrationsClientTest.Mailer => Swoosh.Adapters.Test}
    )
  end

  setup do
    start_supervised!(Reporter)
    on_exit(&Caliper.Integrations.Tesla.reset_url_warning/0)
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

  # The poller writes on its own schedule; the reporter is started before the
  # Finch instance in these tests, so the first poll predates the pool.
  defp eventually(fun, attempts \\ 50) do
    cond do
      fun.() -> true
      attempts == 0 -> false
      true -> Process.sleep(20) && eventually(fun, attempts - 1)
    end
  end

  defp request(opts \\ []) do
    %Finch.Request{
      scheme: Keyword.get(opts, :scheme, :https),
      host: Keyword.get(opts, :host, "api.example.com"),
      port: Keyword.get(opts, :port, 443),
      method: Keyword.get(opts, :method, "GET"),
      path: Keyword.get(opts, :path, "/users/8f3a-2b11-4c7e"),
      query: nil,
      headers: [],
      body: nil,
      private: Keyword.get(opts, :private, %{})
    }
  end

  # ---------------------------------------------------------------------------
  # Finch
  # ---------------------------------------------------------------------------

  describe "Finch requests" do
    test "the request span records duration and outcome without leaking the path" do
      for _ <- 1..3 do
        :telemetry.execute(
          [:finch, :request, :stop],
          %{duration: 12 * @ms},
          %{name: MyFinch, request: request(), result: {:ok, :whatever}}
        )
      end

      out = scrape()

      assert out =~
               ~s(caliper_finch_requests_total{name="MyFinch",method="GET",result="ok",host="api.example.com",route="none"} 3)

      refute out =~ "8f3a-2b11-4c7e"

      [sum] = lines(~s(caliper_finch_request_duration_milliseconds_sum{))
      assert_in_delta value(sum), 36.0, 0.01
    end

    test "a caller-supplied private label becomes the route tag" do
      :telemetry.execute(
        [:finch, :request, :stop],
        %{duration: 5 * @ms},
        %{
          name: MyFinch,
          request: request(private: %{caliper_route: "/users/:id"}),
          result: {:ok, :whatever}
        }
      )

      assert scrape() =~ ~s(route="/users/:id"} 1)
    end

    test "an error result is told apart from a successful one without reading the payload" do
      :telemetry.execute(
        [:finch, :request, :stop],
        %{duration: 1 * @ms},
        %{name: MyFinch, request: request(), result: {:error, %RuntimeError{}}}
      )

      assert scrape() =~
               ~s(caliper_finch_requests_total{name="MyFinch",method="GET",result="error")
    end

    test "exceptions are counted by kind and bounded reason" do
      :telemetry.execute(
        [:finch, :request, :exception],
        %{duration: 2 * @ms},
        %{
          name: MyFinch,
          request: request(method: "POST"),
          kind: :exit,
          reason: {:timeout, {NimblePool, :checkout, []}},
          stacktrace: []
        }
      )

      assert scrape() =~
               ~s(caliper_finch_request_exceptions_total{name="MyFinch",method="POST",kind="exit",reason="timeout")
    end
  end

  describe "Finch pool saturation" do
    test "queue duration is recorded, which is the pool-saturation signal" do
      for us <- [120, 340, 900] do
        :telemetry.execute(
          [:finch, :queue, :stop],
          %{
            duration: :erlang.convert_time_unit(us, :microsecond, :native),
            idle_time: :erlang.convert_time_unit(4, :millisecond, :native)
          },
          %{name: MyFinch, request: request(), pool: self()}
        )
      end

      [count] =
        lines(
          ~s(caliper_finch_queue_duration_milliseconds_count{name="MyFinch",host="api.example.com")
        )

      assert value(count) == 3

      [sum] =
        lines(
          ~s(caliper_finch_queue_duration_milliseconds_sum{name="MyFinch",host="api.example.com")
        )

      # 120 + 340 + 900 microseconds, reported in milliseconds.
      assert_in_delta value(sum), 1.36, 0.001

      [idle] =
        lines(
          ~s(caliper_finch_queue_idle_time_milliseconds_sum{name="MyFinch",host="api.example.com")
        )

      assert_in_delta value(idle), 12.0, 0.01
    end

    test "sub-millisecond checkouts land in distinct buckets rather than one floor bucket" do
      for us <- [5, 5_000] do
        :telemetry.execute(
          [:finch, :queue, :stop],
          %{duration: :erlang.convert_time_unit(us, :microsecond, :native), idle_time: 0},
          %{name: MyFinch, request: request(), pool: self()}
        )
      end

      buckets = lines(~s(caliper_finch_queue_duration_milliseconds_bucket{))

      # The 5µs sample must not already be in the same cumulative bucket as the
      # 5ms one: a histogram that cannot separate those cannot show saturation.
      assert Enum.any?(buckets, &(value(&1) == 1))
    end

    test "the pool poller skips cleanly when pool metrics are off" do
      start_supervised!({Finch, name: BareFinch, pools: %{"http://localhost:4321" => [size: 2]}})

      target = [{BareFinch, "http://localhost:4321", [name: BareFinch]}]

      assert Caliper.Integrations.Finch.pool_connections(target) == :skip
      assert Caliper.Integrations.Finch.pool_in_flight_requests(target) == :skip
      assert Caliper.Integrations.Finch.pool_connections([]) == :skip
    end

    test "pool slots are exported once an instance opts into pool metrics" do
      start_supervised!(
        {Finch,
         name: PooledFinch,
         pools: %{"http://localhost:4321" => [size: 3, count: 2, start_pool_metrics?: true]}}
      )

      # Two shards of three slots each, none checked out.
      assert eventually(fn ->
               lines(~s(caliper_finch_pool_connections{)) |> Enum.map(&value/1) |> Enum.sort() ==
                 [0, 0, 3, 3]
             end)

      out = scrape()

      assert out =~
               ~s(caliper_finch_pool_connections{name="Caliper.IntegrationsClientTest.PooledFinch",scheme="http",host="localhost",port="4321")

      assert out =~ ~s(index="1",kind="available"} 3)
      assert out =~ ~s(index="2",kind="in_use"} 0)
    end

    test "the pool poller skips cleanly when the instance is not running" do
      target = [{:"caliper-no-such-finch", "http://localhost:4321", [name: :none]}]

      assert Caliper.Integrations.Finch.pool_connections(target) == :skip
    end
  end

  describe "Finch connections" do
    test "status is tagged on the receive span, where Finch actually reports it" do
      for status <- [200, 200, 503] do
        :telemetry.execute(
          [:finch, :recv, :stop],
          %{duration: 3 * @ms, idle_time: 0},
          %{name: MyFinch, request: request(), status: status, headers: [{"set-cookie", "s=1"}]}
        )
      end

      out = scrape()

      assert out =~
               ~s(caliper_finch_responses_total{name="MyFinch",status="200",host="api.example.com"} 2)

      assert out =~
               ~s(caliper_finch_responses_total{name="MyFinch",status="503",host="api.example.com"} 1)

      # Response headers carry cookies and credentials; they are never a label.
      refute out =~ "set-cookie"
    end

    test "connects and reuses are separate families, which is the reuse rate" do
      meta = %{name: MyFinch, scheme: :https, host: "api.example.com", port: 443}

      :telemetry.execute([:finch, :connect, :stop], %{duration: 40 * @ms}, meta)
      for _ <- 1..9, do: :telemetry.execute([:finch, :reused_connection], %{}, meta)

      out = scrape()

      assert out =~
               ~s(caliper_finch_reused_connections_total{name="MyFinch",scheme="https",host="api.example.com"} 9)

      [count] = lines(~s(caliper_finch_connect_duration_milliseconds_count{))
      assert value(count) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Tesla
  # ---------------------------------------------------------------------------

  defp tesla_stop(env, extra \\ %{}, ms \\ 9) do
    :telemetry.execute(
      [:tesla, :request, :stop],
      %{duration: ms * @ms},
      Map.merge(%{env: env}, extra)
    )
  end

  defp env(opts \\ []) do
    %Tesla.Env{
      method: Keyword.get(opts, :method, :get),
      url: Keyword.get(opts, :url, "https://api.example.com/users/42"),
      status: Keyword.get(opts, :status, 200),
      opts: Keyword.get(opts, :opts, [])
    }
  end

  describe "Tesla" do
    test "a resolved url never becomes a label; the host does" do
      capture_log(fn ->
        tesla_stop(env(url: "https://api.example.com/users/42"))
        tesla_stop(env(url: "https://api.example.com/users/43"))
      end)

      out = scrape()

      refute out =~ "/users/42"
      refute out =~ "/users/43"

      assert out =~
               ~s(caliper_tesla_requests_total{method="get",status="200",url="api.example.com"} 2)
    end

    test "req_url from KeepRequest + PathParams becomes the url label" do
      capture_log(fn ->
        tesla_stop(
          env(
            url: "https://api.example.com/users/42",
            opts: [req_url: "https://api.example.com/users/:id"]
          )
        )
      end)

      out = scrape()

      assert out =~ ~s(url="https://api.example.com/users/:id"} 1)
      refute out =~ "/users/42"
    end

    test "the KeepRequest warning fires once and not twice" do
      Caliper.Integrations.Tesla.reset_url_warning()

      first = capture_log(fn -> tesla_stop(env()) end)
      second = capture_log(fn -> tesla_stop(env()) end)

      assert first =~ "Tesla.Middleware.KeepRequest"
      assert second == ""
    end

    test "a templated url does not arm the warning" do
      Caliper.Integrations.Tesla.reset_url_warning()

      assert capture_log(fn ->
               tesla_stop(env(opts: [req_url: "https://api.example.com/users/:id"]))
             end) == ""
    end

    test "an {:error, reason} stop is counted as an error, not only as an exception" do
      capture_log(fn ->
        tesla_stop(env(status: nil), %{error: :econnrefused})
      end)

      out = scrape()

      assert out =~
               ~s(caliper_tesla_request_errors_total{method="get",status="",url="api.example.com",error="econnrefused"} 1)

      # The same event still feeds the overall request count.
      assert out =~
               ~s(caliper_tesla_requests_total{method="get",status="",url="api.example.com"} 1)
    end

    test "a successful stop does not feed the error counter" do
      capture_log(fn -> tesla_stop(env()) end)

      assert lines(~s(caliper_tesla_request_errors_total{)) == []
    end

    test "exceptions are counted by kind and bounded reason" do
      :telemetry.execute(
        [:tesla, :request, :exception],
        %{duration: 4 * @ms},
        %{env: env(), kind: :error, reason: %RuntimeError{}, stacktrace: []}
      )

      assert scrape() =~
               ~s(caliper_tesla_request_exceptions_total{method="get",kind="error",reason="RuntimeError"} 1)
    end
  end

  # ---------------------------------------------------------------------------
  # Swoosh
  # ---------------------------------------------------------------------------

  describe "Swoosh" do
    test "deliveries are tagged by mailer and adapter, never by recipient" do
      email = Swoosh.Email.new(to: "someone@example.com", subject: "Secret subject")

      for _ <- 1..2 do
        :telemetry.execute(
          [:swoosh, :deliver, :stop],
          %{duration: 20 * @ms},
          %{mailer: Mailer, email: email, config: [], result: %{id: "provider-id"}}
        )
      end

      out = scrape()

      assert out =~
               ~s(caliper_swoosh_deliveries_total{mailer="Caliper.IntegrationsClientTest.Mailer",adapter="Swoosh.Adapters.Test"} 2)

      refute out =~ "someone@example.com"
      refute out =~ "Secret subject"
      refute out =~ "provider-id"

      [sum] = lines(~s(caliper_swoosh_delivery_duration_milliseconds_sum{))
      assert_in_delta value(sum), 40.0, 0.01
    end

    test "a rejected delivery is counted even though nothing raised" do
      :telemetry.execute(
        [:swoosh, :deliver, :stop],
        %{duration: 1 * @ms},
        %{mailer: Mailer, email: Swoosh.Email.new(), config: [], error: {:unauthorized, 401}}
      )

      assert scrape() =~
               ~s(caliper_swoosh_delivery_errors_total{mailer="Caliper.IntegrationsClientTest.Mailer",adapter="Swoosh.Adapters.Test",error="unauthorized"} 1)
    end

    test "deliver_many is its own family and counts the batch size" do
      emails = for i <- 1..5, do: Swoosh.Email.new(to: "user#{i}@example.com")

      :telemetry.execute(
        [:swoosh, :deliver_many, :stop],
        %{duration: 30 * @ms},
        %{mailer: Mailer, emails: emails, config: [], result: []}
      )

      out = scrape()

      assert out =~ ~s(caliper_swoosh_bulk_deliveries_total{)
      assert out =~ ~s(caliper_swoosh_bulk_emails_total{)
      refute out =~ "user3@example.com"

      [bulk] = lines(~s(caliper_swoosh_bulk_emails_total{))
      assert value(bulk) == 5

      # One call, five emails: the counts must not be the same number.
      [calls] = lines(~s(caliper_swoosh_bulk_deliveries_total{))
      assert value(calls) == 1
    end

    test "exceptions are counted by kind" do
      :telemetry.execute(
        [:swoosh, :deliver, :exception],
        %{duration: 2 * @ms},
        %{
          mailer: Mailer,
          email: Swoosh.Email.new(),
          config: [],
          kind: :error,
          reason: %RuntimeError{},
          stacktrace: []
        }
      )

      assert scrape() =~ ~s(kind="error"} 1)
      assert scrape() =~ "caliper_swoosh_delivery_exceptions_total{"
    end

    test "an unknown mailer resolves to a bounded adapter label instead of raising" do
      :telemetry.execute(
        [:swoosh, :deliver, :stop],
        %{duration: 1 * @ms},
        %{mailer: SomeOther.Mailer, email: Swoosh.Email.new(), config: [], result: %{}}
      )

      assert scrape() =~ ~s(mailer="SomeOther.Mailer",adapter="unknown"} 1)
    end

    test "an adapter named in the delivery config wins over the resolved one" do
      :telemetry.execute(
        [:swoosh, :deliver, :stop],
        %{duration: 1 * @ms},
        %{
          mailer: SomeOther.Mailer,
          email: Swoosh.Email.new(),
          config: [adapter: Swoosh.Adapters.Local],
          result: %{}
        }
      )

      assert scrape() =~ ~s(adapter="Swoosh.Adapters.Local"} 1)
    end
  end
end
