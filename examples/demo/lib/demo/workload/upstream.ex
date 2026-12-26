defmodule Demo.Workload.Upstream do
  @moduledoc """
  Real outbound HTTP, so the Req metrics in the dashboard are measured rather
  than synthesised.

  Three upstreams with deliberately different failure modes:

    * `prometheus` — the container in the docker stack. Healthy, fast, real.
    * `flaky` — a local Bandit server that answers 500 about a third of the
      time, so `req_retries_total` is non-zero and the ratio against
      `finch_requests_total` is visible.
    * `missing` — a closed port. Every call exhausts its retries and lands on
      `req_exceptions_total`, with a duration dominated by backoff.

  All three go through one `Caliper.Req.attach/2` client each, so `client` is
  the dimension to group by.
  """

  use GenServer

  @interval 1_000
  @flaky_port 9571
  @missing_port 9572

  @routes ["/-/healthy", "/-/ready", "/api/v1/status/runtimeinfo"]

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    {:ok, _} = Bandit.start_link(plug: __MODULE__.Flaky, port: @flaky_port, startup_log: false)

    state = %{
      prometheus: client("prometheus", "http://localhost:9090"),
      flaky: client("flaky", "http://localhost:#{@flaky_port}"),
      # Nothing listens here. `retry: :transient` still applies, so each call
      # costs the full backoff ladder before failing — which is the point.
      missing: client("missing", "http://localhost:#{@missing_port}")
    }

    schedule()
    {:ok, state}
  end

  @impl true
  def handle_info(:tick, state) do
    # Fire and forget: a 2s backoff ladder on the dead upstream must not stall
    # the other two, and the metrics are emitted from the calling process.
    for {key, req} <- state do
      Task.start(fn -> call(key, req) end)
    end

    schedule()
    {:noreply, state}
  end

  defp call(:prometheus, req) do
    request(req, Enum.random(@routes))
  end

  defp call(:flaky, req) do
    # `path_params` is what makes `route` a bounded label without any further
    # configuration: Req writes the template into its own private and
    # `Caliper.Req` reads it.
    request(req, "/items/:id", id: Enum.random(1..10_000))
  end

  defp call(:missing, req) do
    request(req, "/healthz")
  end

  defp request(req, url, path_params \\ []) do
    Req.get(req, url: url, path_params: path_params)
  rescue
    # A transport failure after retries is already counted on
    # `req_exceptions_total`; raising out of a Task would only add noise.
    _ -> :error
  end

  defp client(name, base_url) do
    [
      base_url: base_url,
      max_retries: 2,
      retry_delay: 200,
      receive_timeout: 2_000,
      retry_log_level: false
    ]
    |> Req.new()
    |> Caliper.Req.attach(client: name)
  end

  defp schedule, do: Process.send_after(self(), :tick, @interval)

  @doc false
  def missing_port, do: @missing_port

  defmodule Flaky do
    @moduledoc "An upstream that fails often enough to exercise the retry path."

    @behaviour Plug

    @impl true
    def init(opts), do: opts

    @impl true
    def call(conn, _opts) do
      Process.sleep(Enum.random(1..40))

      status = Enum.random([200, 200, 200, 201, 404, 500, 503])
      Plug.Conn.send_resp(conn, status, ~s({"status":#{status}}))
    end
  end
end
