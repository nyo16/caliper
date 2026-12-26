if Code.ensure_loaded?(Plug) do
  defmodule Caliper.Sink.Prometheus.Plug do
    @moduledoc """
    Serves a reporter's Prometheus exposition.

        plug Caliper.Sink.Prometheus.Plug,
          reporter: MyApp.Metrics,
          path: "/metrics",
          auth: {:bearer, {:system, "METRICS_TOKEN"}}

    The response is built as iodata and handed straight to the socket, and the
    scrape runs in an ephemeral `Task` so the (potentially large) binary heap it
    touches is reclaimed when the task exits rather than growing the connection
    process.
    """

    @behaviour Plug

    import Plug.Conn

    @impl true
    def init(opts) do
      %{
        reporter: Keyword.fetch!(opts, :reporter),
        path: opts |> Keyword.get(:path, "/metrics") |> split_path(),
        auth: Keyword.get(opts, :auth)
      }
    end

    @impl true
    def call(%Plug.Conn{request_path: _} = conn, %{path: path} = opts) do
      if conn.path_info == path and conn.method == "GET" do
        serve(conn, opts)
      else
        conn
      end
    end

    defp serve(conn, %{auth: auth} = opts) do
      if authorized?(conn, auth) do
        task = Task.async(fn -> IO.iodata_to_binary(Caliper.scrape(opts.reporter)) end)
        body = Task.await(task, 30_000)

        conn
        |> put_resp_content_type("text/plain; version=0.0.4", "utf-8")
        |> send_resp(200, body)
        |> halt()
      else
        conn
        |> put_resp_header("www-authenticate", "Bearer")
        |> send_resp(401, "unauthorized")
        |> halt()
      end
    end

    defp authorized?(_conn, nil), do: true

    defp authorized?(conn, {:bearer, token}) do
      expected = resolve(token)

      case get_req_header(conn, "authorization") do
        ["Bearer " <> given] -> Plug.Crypto.secure_compare(given, expected)
        _ -> false
      end
    end

    defp authorized?(conn, {:basic, user, password}) do
      expected = Base.encode64("#{resolve(user)}:#{resolve(password)}")

      case get_req_header(conn, "authorization") do
        ["Basic " <> given] -> Plug.Crypto.secure_compare(given, expected)
        _ -> false
      end
    end

    defp resolve({:system, var}), do: System.get_env(var) || ""
    defp resolve(value) when is_binary(value), do: value

    defp split_path(path), do: path |> String.split("/", trim: true)
  end
end
