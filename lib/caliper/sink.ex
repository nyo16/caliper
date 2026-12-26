defmodule Caliper.Sink do
  @moduledoc """
  The sink contract.

  A sink *reads* snapshots. It never owns storage and is never on the observe
  path, which is the difference between Caliper and both of the designs it
  borrows from: `metrics-rs` gives every exporter its own registry (install two
  and you store everything twice), and `yabeda` loops over adapters inside
  `increment` (install two and every observation does two backend writes).

  Adding a sink here costs one periodic read.

  ## Capabilities

  A sink declares which metric kinds and temporalities it can represent so that
  a mismatch is reported once, at boot, with the metric names — instead of being
  silently dropped at the first scrape (`peep` logs and drops `summary`;
  `telemetry_metrics_prometheus_core` logs and drops it too).
  """

  @type capability ::
          :counter | :sum | :gauge | :histogram | :exponential_histogram | :delta | :cumulative

  @doc "A stable short name, used for per-metric `sinks:` routing."
  @callback name() :: atom()

  @doc "What this sink can represent."
  @callback capabilities() :: [capability()]

  @doc """
  The child spec for this sink, or `:ignore` for a purely passive sink such as
  a Prometheus endpoint mounted by the host application.
  """
  @callback child_spec(reporter :: module(), opts :: keyword()) ::
              Supervisor.child_spec() | :ignore

  @optional_callbacks child_spec: 2

  @doc false
  def check!(sinks, metrics) do
    for {module, _opts} <- sinks,
        Code.ensure_loaded?(module),
        function_exported?(module, :capabilities, 0),
        caps = module.capabilities(),
        metric <- metrics,
        routed?(metric, module.name()),
        metric.kind not in caps do
      raise ArgumentError,
            "#{inspect(module)} cannot represent #{metric.kind} metric #{metric.prom_name}. " <>
              "Route it elsewhere with `sinks: [...]` on the metric, or drop the sink."
    end

    :ok
  end

  defp routed?(%{sinks: :all}, _), do: true
  defp routed?(%{sinks: list}, name), do: name in list
end
