defmodule Caliper.IntegrationsWebTest do
  use ExUnit.Case, async: false

  @ms :erlang.convert_time_unit(1, :millisecond, :native)

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.Phoenix, channel_events: ~w(new_msg typing))
    integration(Caliper.Integrations.Bandit)
    integration(Caliper.Integrations.Cowboy)
  end

  defmodule DemoChannel do
    @moduledoc false
  end

  defmodule DemoSocket do
    @moduledoc false
  end

  defmodule DemoPlug do
    @moduledoc false
  end

  defmodule DemoSock do
    @moduledoc false
  end

  setup do
    # Phoenix installs its own logger handlers on these events and expects real
    # conns, sockets and views behind them; everything emitted below is
    # synthetic.
    for event <- [
          [:phoenix, :endpoint, :start],
          [:phoenix, :endpoint, :stop],
          [:phoenix, :router_dispatch, :start],
          [:phoenix, :error_rendered],
          [:phoenix, :socket_connected],
          [:phoenix, :channel_joined],
          [:phoenix, :channel_handled_in]
        ] do
      :telemetry.detach({Phoenix.Logger, event})
    end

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

  defp one(prefix) do
    assert [line] = lines(prefix), "expected exactly one series matching #{prefix}"
    value(line)
  end

  # ---------------------------------------------------------------------------
  # Phoenix
  # ---------------------------------------------------------------------------

  defp dispatch(opts) do
    conn = %{method: Keyword.get(opts, :method, "GET"), status: Keyword.get(opts, :status, 200)}

    :telemetry.execute(
      [:phoenix, :router_dispatch, :stop],
      %{duration: Keyword.get(opts, :ms, 4) * @ms},
      %{
        conn: conn,
        route: Keyword.fetch!(opts, :route),
        plug: DemoPlug,
        plug_opts: :show,
        path_params: %{"id" => "42"},
        pipe_through: [:browser]
      }
    )
  end

  describe "Phoenix" do
    test "the route template is the label, not the path, and many ids are one series" do
      for _ <- 1..25, do: dispatch(route: "/users/:id", ms: 4, status: 200)
      dispatch(route: "/health", status: 200)

      assert one(~s(caliper_phoenix_requests_total{route="/users/:id",method="GET",status="200"})) ==
               25

      assert one(~s(caliper_phoenix_requests_total{route="/health",method="GET",status="200"})) ==
               1

      # Two routes, two series. Twenty-six distinct ids made no difference.
      assert length(lines("caliper_phoenix_requests_total{")) == 2

      duration =
        one(
          ~s(caliper_phoenix_request_duration_milliseconds_sum{route="/users/:id",method="GET",status="200")
        )

      assert_in_delta duration, 100.0, 0.01
    end

    test "status is tagged and separates a failing route from a healthy one" do
      dispatch(route: "/users/:id", status: 200)
      dispatch(route: "/users/:id", status: 500)
      dispatch(route: "/users/:id", status: 500)

      assert one(~s(caliper_phoenix_requests_total{route="/users/:id",method="GET",status="500"})) ==
               2
    end

    test "a raise is counted by route, kind and unwrapped reason class" do
      :telemetry.execute(
        [:phoenix, :router_dispatch, :exception],
        %{duration: 2 * @ms},
        %{
          conn: %{method: "POST", status: 500},
          route: "/users/:id",
          kind: :error,
          # Phoenix wraps a controller raise before re-raising it.
          reason: %Plug.Conn.WrapperError{
            conn: %{},
            kind: :error,
            reason: %RuntimeError{message: "boom"},
            stack: []
          },
          stacktrace: []
        }
      )

      assert one(
               ~s(caliper_phoenix_request_exceptions_total{route="/users/:id",kind="error",reason="RuntimeError"})
             ) == 1

      assert lines("caliper_phoenix_requests_total{") == []
    end

    test "the endpoint pipeline is timed without a route, so the router delta is measurable" do
      dispatch(route: "/users/:id", ms: 4)

      :telemetry.execute([:phoenix, :endpoint, :stop], %{duration: 10 * @ms}, %{
        conn: %{method: "GET", status: 200},
        options: []
      })

      pipeline =
        one(~s(caliper_phoenix_pipeline_duration_milliseconds_sum{method="GET",status="200"))

      router =
        one(
          ~s(caliper_phoenix_request_duration_milliseconds_sum{route="/users/:id",method="GET",status="200")
        )

      assert_in_delta pipeline, 10.0, 0.01
      assert_in_delta pipeline - router, 6.0, 0.02
    end

    test "error_rendered catches responses the router never dispatched" do
      :telemetry.execute([:phoenix, :error_rendered], %{duration: @ms}, %{
        conn: %{method: "GET", status: 404},
        status: 404,
        kind: :error,
        reason: %{__struct__: Phoenix.Router.NoRouteError},
        stacktrace: []
      })

      assert one(~s(caliper_phoenix_errors_rendered_total{status="404",kind="error"})) == 1
      assert lines("caliper_phoenix_requests_total{") == []
    end

    test "socket connects are counted by transport and result" do
      for result <- [:ok, :ok, :error] do
        :telemetry.execute([:phoenix, :socket_connected], %{duration: 3 * @ms}, %{
          endpoint: DemoSocket,
          transport: :websocket,
          params: %{"token" => "secret"},
          connect_info: %{},
          vsn: "2.0.0",
          user_socket: DemoSocket,
          result: result,
          serializer: nil
        })
      end

      labels = ~s(transport="websocket",result="ok",user_socket="#{inspect(DemoSocket)}")
      assert one("caliper_phoenix_socket_connections_total{#{labels}}") == 2

      assert one(
               ~s(caliper_phoenix_socket_connections_total{transport="websocket",result="error",user_socket="#{inspect(DemoSocket)}"})
             ) == 1

      assert_in_delta one("caliper_phoenix_socket_connect_duration_milliseconds_sum{#{labels}"),
                      6.0,
                      0.01
    end

    test "channel joins are tagged by module, never by topic" do
      socket = %{channel: DemoChannel, topic: "room:a1b2c3", transport: :websocket}

      :telemetry.execute([:phoenix, :channel_joined], %{duration: 5 * @ms}, %{
        result: :ok,
        params: %{},
        socket: socket
      })

      :telemetry.execute([:phoenix, :channel_joined], %{duration: @ms}, %{
        result: :error,
        params: %{},
        socket: %{socket | topic: "room:d4e5f6"}
      })

      refute scrape() =~ "room:"

      assert one(
               ~s(caliper_phoenix_channel_joins_total{channel="#{inspect(DemoChannel)}",result="ok"})
             ) == 1

      assert one(
               ~s(caliper_phoenix_channel_joins_total{channel="#{inspect(DemoChannel)}",result="error"})
             ) == 1
    end

    test "channel events outside the allow-list fold into one series" do
      socket = %{channel: DemoChannel, topic: "room:lobby", transport: :websocket}

      for event <- ["new_msg", "new_msg", "typing", "hax-1", "hax-2", "hax-3"] do
        :telemetry.execute([:phoenix, :channel_handled_in], %{duration: 2 * @ms}, %{
          event: event,
          params: %{},
          socket: socket
        })
      end

      channel = inspect(DemoChannel)

      assert one(~s(caliper_phoenix_channel_messages_total{channel="#{channel}",event="new_msg"})) ==
               2

      assert one(~s(caliper_phoenix_channel_messages_total{channel="#{channel}",event="typing"})) ==
               1

      # Three unlisted names, one series.
      assert one(
               ~s(caliper_phoenix_channel_messages_total{channel="#{channel}",event="#{Caliper.overflow_value()}"})
             ) == 3
    end
  end

  # ---------------------------------------------------------------------------
  # Bandit
  # ---------------------------------------------------------------------------

  defp bandit_request(opts) do
    measurements =
      %{
        duration: Keyword.get(opts, :ms, 3) * @ms,
        req_body_bytes: Keyword.get(opts, :req_bytes, 0),
        resp_body_bytes: Keyword.get(opts, :resp_bytes, 100)
      }
      |> maybe_put(:resp_uncompressed_body_bytes, Keyword.get(opts, :uncompressed))
      |> maybe_put(:resp_compression_method, Keyword.get(opts, :compression))

    metadata =
      %{telemetry_span_context: make_ref(), plug: {DemoPlug, []}}
      |> maybe_put(:conn, Keyword.get(opts, :conn, %{method: "GET", status: 200}))
      |> maybe_put(:error, Keyword.get(opts, :error))

    :telemetry.execute([:bandit, :request, :stop], measurements, metadata)
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  describe "Bandit" do
    test "byte counters are summed per plug, method and status" do
      bandit_request(req_bytes: 30, resp_bytes: 1_000)
      bandit_request(req_bytes: 12, resp_bytes: 500)

      labels = ~s({plug="#{inspect(DemoPlug)}",method="GET",status="200"})

      assert one("caliper_bandit_requests_total#{labels}") == 2
      assert one("caliper_bandit_request_body_bytes_total#{labels}") == 42
      assert one("caliper_bandit_response_body_bytes_total#{labels}") == 1_500
    end

    test "compression ratio is exact because both sides count only compressed responses" do
      bandit_request(resp_bytes: 250, uncompressed: 1_000, compression: "gzip")
      bandit_request(resp_bytes: 150, uncompressed: 1_000, compression: "gzip")
      # Uncompressed response: in response_body_bytes, out of the ratio.
      bandit_request(resp_bytes: 777)

      labels = ~s({plug="#{inspect(DemoPlug)}",method="GET",status="200"})

      assert one("caliper_bandit_uncompressed_response_bytes_total#{labels}") == 2_000
      assert one("caliper_bandit_compressed_response_bytes_total#{labels}") == 400
      assert one("caliper_bandit_response_body_bytes_total#{labels}") == 1_177
    end

    test "a stop with no conn is recorded rather than crashing the handler" do
      bandit_request(conn: nil, error: "Request line HTTP error: :too_long", resp_bytes: 0)
      bandit_request(req_bytes: 5)

      # The handler survived: the well-formed request after it still landed.
      assert one(
               ~s(caliper_bandit_requests_total{plug="#{inspect(DemoPlug)}",method="GET",status="200"})
             ) == 1

      assert one(
               ~s(caliper_bandit_requests_total{plug="#{inspect(DemoPlug)}",method="unknown",status="unknown"})
             ) == 1

      assert one(~s(caliper_bandit_request_errors_total{plug="#{inspect(DemoPlug)}"})) == 1

      # The free-form error message never reaches a label.
      refute scrape() =~ "Request line"
    end

    test "exceptions are counted by kind and exception module" do
      :telemetry.execute([:bandit, :request, :exception], %{monotonic_time: 0}, %{
        plug: {DemoPlug, []},
        kind: :exit,
        exception: %RuntimeError{message: "boom"},
        stacktrace: []
      })

      assert one(
               ~s(caliper_bandit_request_exceptions_total{plug="#{inspect(DemoPlug)}",kind="exit",exception="RuntimeError"})
             ) == 1
    end

    test "websocket frame measurements are aggregated, not exported one by one" do
      counts =
        for type <- [:text, :binary, :ping, :pong, :connection_close, :continuation],
            dir <- [:recv, :send],
            into: %{} do
          {:"#{dir}_#{type}_frame_count", 2}
        end

      bytes =
        for type <- [:text, :binary, :ping, :pong, :connection_close, :continuation],
            dir <- [:recv, :send],
            into: %{} do
          {:"#{dir}_#{type}_frame_bytes", 10}
        end

      :telemetry.execute([:bandit, :websocket, :start], %{monotonic_time: 0, compress: nil}, %{
        websock: DemoSock
      })

      :telemetry.execute(
        [:bandit, :websocket, :stop],
        Map.merge(counts, Map.put(bytes, :duration, 20 * @ms)),
        %{websock: DemoSock}
      )

      labels = ~s({websock="#{inspect(DemoSock)}"})

      assert one("caliper_bandit_websocket_sessions_started_total#{labels}") == 1
      assert one("caliper_bandit_websocket_sessions_ended_total#{labels}") == 1
      assert one("caliper_bandit_websocket_frames_received_total#{labels}") == 12
      assert one("caliper_bandit_websocket_frames_sent_total#{labels}") == 12
      assert one("caliper_bandit_websocket_received_bytes_total#{labels}") == 60
      assert one("caliper_bandit_websocket_sent_bytes_total#{labels}") == 60

      # Six frame types collapsed into four families, not twenty-four.
      refute scrape() =~ "frame_count"
      refute scrape() =~ "continuation"
    end
  end

  # ---------------------------------------------------------------------------
  # Cowboy
  # ---------------------------------------------------------------------------

  defp cowboy_request(opts) do
    measurements = %{
      duration: Keyword.get(opts, :ms, 6) * @ms,
      req_body_duration: Keyword.get(opts, :body_ms, 2) * @ms,
      resp_duration: Keyword.get(opts, :resp_ms, 1) * @ms,
      req_body_length: Keyword.get(opts, :req_bytes, 0),
      resp_body_length: Keyword.get(opts, :resp_bytes, 64)
    }

    metadata =
      %{
        pid: self(),
        streamid: 1,
        req: %{
          method: Keyword.get(opts, :method, "GET"),
          scheme: "http",
          host: "localhost",
          path: "/users/#{System.unique_integer([:positive])}",
          qs: ""
        },
        resp_headers: %{},
        resp_status: Keyword.get(opts, :status, 200),
        ref: :http
      }
      |> maybe_put(:error, Keyword.get(opts, :error))

    :telemetry.execute([:cowboy, :request, :stop], measurements, metadata)
  end

  describe "Cowboy" do
    test "durations and body sizes are recorded, and the path is never a label" do
      cowboy_request(req_bytes: 100, resp_bytes: 200, ms: 6, body_ms: 2, resp_ms: 1)
      cowboy_request(req_bytes: 50, resp_bytes: 300, ms: 4, body_ms: 1, resp_ms: 1)

      labels = ~s({ref="http",method="GET",status="200"})

      assert one("caliper_cowboy_requests_total#{labels}") == 2
      assert one("caliper_cowboy_request_body_bytes_total#{labels}") == 150
      assert one("caliper_cowboy_response_body_bytes_total#{labels}") == 500

      assert_in_delta one("caliper_cowboy_request_duration_milliseconds_sum#{labels}"), 10.0, 0.01

      assert_in_delta one("caliper_cowboy_request_body_duration_milliseconds_sum#{labels}"),
                      3.0,
                      0.01

      assert_in_delta one("caliper_cowboy_response_duration_milliseconds_sum#{labels}"), 2.0, 0.01

      # Two requests to two distinct paths produced one series.
      assert length(lines("caliper_cowboy_requests_total{")) == 1
      refute scrape() =~ "/users/"
    end

    test "aborted streams are a separate family tagged by error class only" do
      cowboy_request(error: {:socket_error, :closed, "The socket has been closed."})
      cowboy_request([])

      assert one(~s(caliper_cowboy_request_errors_total{ref="http",error="socket_error"})) == 1
      refute scrape() =~ "has been closed"
    end

    test "early errors are counted even though they never reach a handler" do
      :telemetry.execute(
        [:cowboy, :request, :early_error],
        %{system_time: System.system_time(), resp_body_length: 0},
        %{
          ref: :http,
          pid: self(),
          streamid: 1,
          reason: {:connection_error, :protocol_error, "Malformed request-line."},
          partial_req: %{},
          resp_headers: %{},
          resp_status: 400
        }
      )

      assert one(
               ~s(caliper_cowboy_early_errors_total{ref="http",status="400",reason="protocol_error"})
             ) == 1

      # No `:stop` event fired, so request counters saw nothing.
      assert lines("caliper_cowboy_requests_total{") == []
    end

    test "request process exits are counted by kind and reason class" do
      :telemetry.execute(
        [:cowboy, :request, :exception],
        %{
          duration: 3 * @ms,
          req_body_duration: 0,
          resp_duration: 0,
          req_body_length: 0,
          resp_body_length: 0
        },
        %{
          pid: self(),
          streamid: 1,
          req: %{method: "POST"},
          resp_headers: %{},
          resp_status: 500,
          ref: :http,
          kind: :exit,
          reason: %RuntimeError{message: "boom"},
          stacktrace: []
        }
      )

      assert one(
               ~s(caliper_cowboy_request_exceptions_total{ref="http",kind="exit",reason="RuntimeError"})
             ) == 1
    end
  end
end
