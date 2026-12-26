defmodule Caliper.Poller do
  @moduledoc """
  Runs polled measurements and writes them straight into storage.

  One poller per distinct interval. There is deliberately no `:telemetry` round
  trip: prom_ex's polling plugins call `:telemetry.execute/3` from a
  `telemetry_poller` MFA, which a handler then converts back into a write,
  paying for an event dispatch, a measurements map and a metadata map per metric
  per poll. A polled gauge already knows exactly which series it is updating.

  A measurement MFA returns either:

    * a number — for a metric with no tags;
    * `[{tag_values, number}]` where `tag_values` is a keyword list or a tuple
      positionally matching the metric's tags;
    * `:skip` to record nothing this round.

  A raising MFA is logged once per minute and keeps running, rather than being
  silently detached the way `telemetry_poller` detaches a failing measurement.
  """

  use GenServer

  require Logger

  alias Caliper.Metric
  alias Caliper.Plan
  alias Caliper.Store

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))
  end

  @impl true
  def init(opts) do
    state = %{
      reporter: Keyword.fetch!(opts, :reporter),
      interval: Keyword.fetch!(opts, :interval),
      metrics: Keyword.fetch!(opts, :metrics),
      last_warning: %{}
    }

    {:ok, state, {:continue, :poll}}
  end

  @impl true
  def handle_continue(:poll, state), do: {:noreply, poll(state)}

  @impl true
  def handle_info(:poll, state), do: {:noreply, poll(state)}

  @doc false
  def poll(state) do
    plan = Plan.fetch!(state.reporter)
    state = Enum.reduce(state.metrics, state, &run(&1, &2, plan))
    Process.send_after(self(), :poll, state.interval)
    state
  end

  defp run(%Metric{poll: {mod, fun, args}} = metric, state, plan) do
    case apply(mod, fun, args) do
      :skip ->
        state

      value when is_number(value) ->
        Store.observe(plan, metric, {}, value)
        state

      results when is_list(results) ->
        Enum.each(results, fn {tags, value} when is_number(value) ->
          Store.observe(plan, metric, tag_tuple(metric, tags), value)
        end)

        state

      other ->
        warn(state, metric, "returned #{inspect(other)}; expected a number, a list or :skip")
    end
  rescue
    error -> warn(state, metric, Exception.message(error))
  end

  defp tag_tuple(_metric, tags) when is_tuple(tags), do: tags

  defp tag_tuple(%Metric{tags: keys}, tags) when is_list(tags) do
    keys |> Enum.map(&Keyword.get(tags, &1, "")) |> List.to_tuple()
  end

  defp warn(state, %Metric{poll: mfa, prom_name: name}, message) do
    now = System.monotonic_time(:millisecond)
    last = Map.get(state.last_warning, name)

    if last == nil or now - last > 60_000 do
      Logger.warning("Caliper poller for #{name} (#{inspect(mfa)}) failed: #{message}")
      %{state | last_warning: Map.put(state.last_warning, name, now)}
    else
      state
    end
  end
end
