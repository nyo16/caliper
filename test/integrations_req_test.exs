defmodule Caliper.IntegrationsReqTest do
  use ExUnit.Case, async: false

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.Req)
  end

  setup do
    start_supervised!(Reporter)
    :ok
  end

  defp scrape, do: Reporter |> Caliper.scrape() |> IO.iodata_to_binary()

  # The reporter namespaces every series with its `:otp_app`.
  defp lines(name) do
    scrape()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, "caliper_" <> name))
  end

  defp value(prefix) do
    case lines(prefix) do
      [] -> nil
      [line] -> parse(line)
      many -> many |> Enum.map(&parse/1) |> Enum.sum()
    end
  end

  defp parse(line) do
    [_, v] = Regex.run(~r/ ([0-9.e+-]+)$/, line)
    if String.contains?(v, "."), do: String.to_float(v), else: String.to_integer(v)
  end

  defp labels(line) do
    [_, inner] = Regex.run(~r/\{(.*)\}/, line)

    Regex.scan(~r/(\w+)="([^"]*)"/, inner)
    |> Map.new(fn [_, k, v] -> {k, v} end)
  end

  # A plug adapter exercises the real pipeline — request steps, response steps,
  # `retry`, `redirect` — without a socket.
  defp client(plug, opts \\ []) do
    {attach, req} = Keyword.split(opts, [:client, :route])

    [plug: plug, retry_delay: 1]
    |> Keyword.merge(req)
    |> Req.new()
    |> Caliper.Req.attach(attach)
  end

  describe "a successful call" do
    test "counts once and records a duration tagged with the final status" do
      req = client(fn conn -> Plug.Conn.send_resp(conn, 201, "ok") end)

      assert {:ok, %{status: 201}} = Req.get(req, url: "https://api.test/widgets")

      assert [line] = lines("req_requests_total")
      assert parse(line) == 1

      assert %{
               "client" => "default",
               "method" => "GET",
               "host" => "api.test",
               "status" => "201",
               "route" => "none"
             } = labels(line)

      assert value("req_duration_milliseconds_count") == 1
    end

    test "carries the client name given to attach/2" do
      req = client(&Plug.Conn.send_resp(&1, 200, ""), client: "stripe")
      Req.get!(req, url: "https://api.test/x")

      assert [line] = lines("req_requests_total")
      assert labels(line)["client"] == "stripe"
    end

    test "records zero retries and zero redirects for a clean call" do
      req = client(&Plug.Conn.send_resp(&1, 200, ""))
      Req.get!(req, url: "https://api.test/x")

      assert value("req_retries_total") == 0
      assert value("req_redirects_total") == 0
    end
  end

  describe "the route label" do
    test "comes from Req's own path_params template, with no configuration" do
      req = client(&Plug.Conn.send_resp(&1, 200, ""))
      Req.get!(req, url: "https://api.test/users/:id", path_params: [id: "8f3a"])

      assert [line] = lines("req_requests_total")
      assert labels(line)["route"] == "/users/:id"
    end

    test "never contains the interpolated path" do
      req = client(&Plug.Conn.send_resp(&1, 200, ""))

      for id <- 1..25 do
        Req.get!(req, url: "https://api.test/users/:id", path_params: [id: id])
      end

      # One series for 25 distinct URLs is the entire point of the template.
      assert [line] = lines("req_requests_total")
      assert parse(line) == 25
      refute labels(line)["route"] =~ ~r/\d/
    end

    test "an explicit private overrides the template" do
      req =
        client(&Plug.Conn.send_resp(&1, 200, ""))
        |> Req.Request.put_private(:caliper_route, "/search")

      Req.get!(req, url: "https://api.test/users/:id", path_params: [id: 1])

      assert [line] = lines("req_requests_total")
      assert labels(line)["route"] == "/search"
    end

    test "attach/2 can set a fixed route for a single-endpoint client" do
      req = client(&Plug.Conn.send_resp(&1, 200, ""), route: "/graphql")
      Req.post!(req, url: "https://api.test/graphql", body: "{}")

      assert [line] = lines("req_requests_total")
      assert labels(line)["route"] == "/graphql"
    end
  end

  describe "retries" do
    test "one call that retries is one request, not one per attempt" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      req =
        client(fn conn ->
          n = Agent.get_and_update(counter, &{&1 + 1, &1 + 1})
          Plug.Conn.send_resp(conn, if(n < 3, do: 500, else: 200), "")
        end)

      assert %{status: 200} = Req.get!(req, url: "https://api.test/flaky")

      # Three attempts over the wire, two retries, one logical call.
      assert Agent.get(counter, & &1) == 3
      assert value("req_requests_total") == 1
      assert value("req_retries_total") == 2
    end

    test "the surviving series is tagged with the final status" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      req =
        client(fn conn ->
          n = Agent.get_and_update(counter, &{&1 + 1, &1 + 1})
          Plug.Conn.send_resp(conn, if(n < 2, do: 500, else: 200), "")
        end)

      Req.get!(req, url: "https://api.test/flaky")

      assert [line] = lines("req_requests_total")
      assert labels(line)["status"] == "200"
    end

    test "duration spans every attempt and the backoff between them" do
      req =
        client(
          fn conn -> Plug.Conn.send_resp(conn, 500, "") end,
          retry_delay: 40,
          max_retries: 2
        )

      Req.get!(req, url: "https://api.test/down")

      assert value("req_retries_total") == 2

      # Two 40ms sleeps happen inside the call. A per-attempt measurement
      # cannot see them; this one must.
      assert value("req_duration_milliseconds_sum") >= 80
    end
  end

  describe "redirects" do
    test "a redirected call keeps the host the caller asked for" do
      req =
        client(fn conn ->
          case conn.request_path do
            "/old" ->
              conn
              |> Plug.Conn.put_resp_header("location", "https://cdn.other/new")
              |> Plug.Conn.send_resp(302, "")

            "/new" ->
              Plug.Conn.send_resp(conn, 200, "")
          end
        end)

      assert %{status: 200} = Req.get!(req, url: "https://api.test/old")

      assert [line] = lines("req_requests_total")
      # Not "cdn.other": a redirect target is chosen by the upstream, so
      # labelling by it lets a third party mint series in our storage.
      assert labels(line)["host"] == "api.test"
      assert labels(line)["status"] == "200"
      assert value("req_redirects_total") == 1
    end
  end

  describe "transport failures" do
    test "an exhausted call lands on the exception metric, counted once" do
      # A raise inside the plug would propagate out of `Req.request/1`; this
      # is the supported way to make the adapter fail the way a socket does,
      # which is what routes the call through Req's error steps.
      req =
        client(
          &Req.Test.transport_error(&1, :closed),
          max_retries: 1
        )

      assert {:error, _} = Req.get(req, url: "https://api.test/gone")

      assert [line] = lines("req_exceptions_total")
      assert parse(line) == 1
      assert %{"kind" => "error", "host" => "api.test"} = labels(line)
      assert value("req_requests_total") == nil
    end

    test "time spent in backoff before giving up is recorded" do
      req =
        client(
          &Req.Test.transport_error(&1, :closed),
          retry_delay: 30,
          max_retries: 2
        )

      Req.get(req, url: "https://api.test/gone")

      assert value("req_exception_duration_milliseconds_count") == 1
      assert value("req_exception_duration_milliseconds_sum") >= 60
    end
  end

  describe "configuration" do
    test "host_tag: false drops the host dimension entirely" do
      defmodule HostlessReporter do
        @moduledoc false
        use Caliper, otp_app: :caliper

        integration(Caliper.Integrations.Req, host_tag: false)
      end

      start_supervised!(HostlessReporter)

      req = client(&Plug.Conn.send_resp(&1, 200, ""))

      # A client that fetches user-supplied URLs: every host is distinct.
      for host <- ~w(a.test b.test c.test) do
        Req.get!(req, url: "https://#{host}/fetch")
      end

      line =
        HostlessReporter
        |> Caliper.scrape()
        |> IO.iodata_to_binary()
        |> String.split("\n")
        |> Enum.find(&String.starts_with?(&1, "caliper_req_requests_total"))

      assert parse(line) == 3
      refute Map.has_key?(labels(line), "host")
    end
  end

  describe "the Finch integration's view of the same calls" do
    # Req never calls `Finch.request/3`; it calls `Finch.stream_while/5`, whose
    # failure is `{:error, exception, acc}`. A result classifier that only
    # knows the two-element shape reports "unknown" for every failed Req call.
    test "a stream_while failure is classified as an error, not unknown" do
      assert Caliper.Integrations.Finch.result(%{result: {:error, %RuntimeError{}, {nil, nil}}}) ==
               :error
    end

    test "a stream_while success is classified as ok" do
      assert Caliper.Integrations.Finch.result(%{result: {:ok, {nil, nil}}}) == :ok
      assert Caliper.Integrations.Finch.result(%{result: {:ok, nil, {nil, nil}}}) == :ok
    end

    test "a shape nobody documented still has a bounded tag value" do
      assert Caliper.Integrations.Finch.result(%{result: :surprise}) == "unknown"
    end
  end

  describe "the plugin in isolation" do
    test "a request without attach/2 emits nothing" do
      Req.get!(Req.new(plug: &Plug.Conn.send_resp(&1, 200, "")), url: "https://api.test/x")

      assert lines("req_requests_total") == []
    end

    test "attaching twice counts once, not twice" do
      # Req concatenates same-named steps rather than replacing them, so a
      # naive attach/2 would emit two events per call and silently double
      # every counter. Refining a shared base client is a normal thing to do.
      req =
        client(&Plug.Conn.send_resp(&1, 200, ""))
        |> Caliper.Req.attach()

      Req.get!(req, url: "https://api.test/x")

      assert value("req_requests_total") == 1
      assert value("req_duration_milliseconds_count") == 1
    end

    test "re-attaching reconfigures instead of being ignored" do
      req =
        client(&Plug.Conn.send_resp(&1, 200, ""), client: "old")
        |> Caliper.Req.attach(client: "new")

      Req.get!(req, url: "https://api.test/x")

      assert [line] = lines("req_requests_total")
      assert labels(line)["client"] == "new"
    end

    test "detach/1 excludes a call from the metrics" do
      req = client(&Plug.Conn.send_resp(&1, 200, ""))

      Req.get!(Caliper.Req.detach(req), url: "https://api.test/healthz")
      Req.get!(req, url: "https://api.test/x")

      assert value("req_requests_total") == 1
    end
  end
end
