defmodule Demo.Workload do
  @moduledoc """
  Shared sampling helpers for the synthetic workload.

  Latencies are drawn from a lognormal distribution because that is what real
  request latency looks like: a tight body with a long right tail. A uniform
  distribution would make every histogram bucket equally interesting and hide
  exactly the behaviour a quantile panel exists to show.
  """

  @native_per_ms :erlang.convert_time_unit(1, :millisecond, :native)

  @doc "A lognormal sample in milliseconds, converted to native time units."
  @spec native_duration(float(), float()) :: pos_integer()
  def native_duration(mu, sigma) do
    ms = :math.exp(:rand.normal(mu, sigma))
    max(1, round(ms * @native_per_ms))
  end

  @doc "Uniform choice from a tuple of alternatives."
  @spec pick(tuple()) :: term()
  def pick(choices), do: :erlang.element(:rand.uniform(tuple_size(choices)), choices)

  @doc """
  Weighted choice over `[{value, weight}]`.

  Weights need not sum to anything in particular.
  """
  @spec weighted([{term(), number()}, ...]) :: term()
  def weighted(pairs) do
    total = Enum.reduce(pairs, 0, fn {_, w}, acc -> acc + w end)
    roll = :rand.uniform() * total

    Enum.reduce_while(pairs, roll, fn {value, weight}, remaining ->
      if remaining <= weight, do: {:halt, value}, else: {:cont, remaining - weight}
    end)
  end
end

defmodule Demo.Workload.Http do
  @moduledoc """
  A fake web application: bursts of requests across a handful of routes, with
  status codes and latencies that differ per route.
  """

  use GenServer

  import Demo.Workload

  @tick 100

  @routes {
    {"/", :fast},
    {"/articles", :medium},
    {"/articles/:id", :medium},
    {"/api/v1/users", :fast},
    {"/api/v1/users/:id", :fast},
    {"/api/v1/search", :slow},
    {"/uploads/:id", :slow},
    {"/healthz", :trivial}
  }

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    state = %{
      ticks: Demo.Metrics.workload_ticks(component: "http"),
      batch: Demo.Metrics.workload_batch_size(component: "http")
    }

    {:ok, state, {:continue, :tick}}
  end

  @impl true
  def handle_continue(:tick, state), do: {:noreply, tick(state)}

  @impl true
  def handle_info(:tick, state), do: {:noreply, tick(state)}

  defp tick(state) do
    batch = 10 + :rand.uniform(30)
    for _ <- 1..batch, do: request()

    Caliper.inc(state.ticks)
    Caliper.observe(state.batch, batch)

    Process.send_after(self(), :tick, @tick)
    state
  end

  defp request do
    {route, speed} = pick(@routes)
    status = status_for(route)

    :telemetry.execute(
      [:demo, :http, :stop],
      %{duration: duration_for(speed, status), resp_bytes: bytes_for(status)},
      %{method: method_for(route), route: route, status: status}
    )
  end

  defp duration_for(_speed, status) when status >= 500, do: native_duration(4.2, 0.4)
  defp duration_for(:trivial, _), do: native_duration(-1.2, 0.3)
  defp duration_for(:fast, _), do: native_duration(1.6, 0.6)
  defp duration_for(:medium, _), do: native_duration(3.0, 0.7)
  defp duration_for(:slow, _), do: native_duration(4.6, 0.9)

  defp status_for("/healthz"), do: 200

  defp status_for("/api/v1/search"),
    do: weighted([{200, 90}, {400, 6}, {500, 4}])

  defp status_for("/uploads/:id"),
    do: weighted([{200, 70}, {201, 20}, {404, 5}, {500, 5}])

  defp status_for(_), do: weighted([{200, 92}, {201, 3}, {404, 4}, {500, 1}])

  defp method_for("/uploads/" <> _), do: weighted([{"POST", 80}, {"PUT", 20}])
  defp method_for("/api/v1/users"), do: weighted([{"GET", 70}, {"POST", 30}])
  defp method_for(_), do: weighted([{"GET", 94}, {"POST", 4}, {"DELETE", 2}])

  defp bytes_for(status) when status >= 400, do: 120 + :rand.uniform(400)
  defp bytes_for(_), do: 800 + :rand.uniform(40_000)
end

defmodule Demo.Workload.Jobs do
  @moduledoc """
  A fake job queue: work drains at a varying rate, so queue depth moves and the
  polled gauge has something to show.

  Depths live in an ETS table rather than GenServer state so that the Caliper
  poller can read them without a `GenServer.call/2` into a process that is busy
  pretending to run jobs.
  """

  use GenServer

  import Demo.Workload

  @tick 250
  @table __MODULE__.Depths

  @queues {"default", "mailers", "media"}
  @workers {"Demo.Worker.Mail", "Demo.Worker.Thumbnail", "Demo.Worker.Reindex"}

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc """
  The poller's measurement MFA: `[{tag_values, value}]`, one entry per queue.
  """
  @spec queue_depths() :: [{keyword(), non_neg_integer()}] | :skip
  def queue_depths do
    case :ets.whereis(@table) do
      :undefined -> :skip
      tid -> Enum.map(:ets.tab2list(tid), fn {queue, depth} -> {[queue: queue], depth} end)
    end
  end

  @impl true
  def init(_opts) do
    table = :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
    :ets.insert(table, Enum.map(Tuple.to_list(@queues), &{&1, 0}))

    state = %{
      ticks: Demo.Metrics.workload_ticks(component: "jobs"),
      batch: Demo.Metrics.workload_batch_size(component: "jobs")
    }

    {:ok, state, {:continue, :tick}}
  end

  @impl true
  def handle_continue(:tick, state), do: {:noreply, tick(state)}

  @impl true
  def handle_info(:tick, state), do: {:noreply, tick(state)}

  defp tick(state) do
    # Arrivals outpace departures in bursts, which is what makes a queue-depth
    # gauge worth plotting at all.
    enqueued = :rand.uniform(12)
    executed = :rand.uniform(10)

    for queue <- Tuple.to_list(@queues) do
      depth = :ets.lookup_element(@table, queue, 2)
      :ets.insert(@table, {queue, min(500, max(0, depth + enqueued - executed))})
    end

    for _ <- 1..executed, do: execute()

    Caliper.inc(state.ticks)
    Caliper.observe(state.batch, executed)

    Process.send_after(self(), :tick, @tick)
    state
  end

  defp execute do
    state = weighted([{"success", 93}, {"failure", 5}, {"snoozed", 2}])

    :telemetry.execute(
      [:demo, :job, :stop],
      %{duration: native_duration(5.0, 1.0), queue_time: native_duration(3.4, 1.4)},
      %{queue: pick(@queues), worker: pick(@workers), state: state}
    )
  end
end

defmodule Demo.Workload.Cache do
  @moduledoc "A fake cache with a different, drifting hit ratio per namespace."

  use GenServer

  import Demo.Workload

  @tick 100

  # Ratios drift over time so `rate(hits) / rate(lookups)` is not a flat line.
  @caches {{"sessions", 0.97}, {"rendered_pages", 0.82}, {"feature_flags", 0.65}}

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    state = %{
      ticks: Demo.Metrics.workload_ticks(component: "cache"),
      batch: Demo.Metrics.workload_batch_size(component: "cache"),
      phase: 0.0
    }

    {:ok, state, {:continue, :tick}}
  end

  @impl true
  def handle_continue(:tick, state), do: {:noreply, tick(state)}

  @impl true
  def handle_info(:tick, state), do: {:noreply, tick(state)}

  defp tick(state) do
    batch = 20 + :rand.uniform(60)
    drift = :math.sin(state.phase) * 0.08

    for _ <- 1..batch, do: lookup(drift)

    Caliper.inc(state.ticks)
    Caliper.observe(state.batch, batch)

    Process.send_after(self(), :tick, @tick)
    %{state | phase: state.phase + 0.02}
  end

  defp lookup(drift) do
    {cache, base_ratio} = pick(@caches)
    result = if :rand.uniform() < base_ratio + drift, do: "hit", else: "miss"

    :telemetry.execute([:demo, :cache, :lookup], %{count: 1}, %{cache: cache, result: result})
  end
end
