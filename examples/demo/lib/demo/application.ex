defmodule Demo.Application do
  @moduledoc """
  Starts the reporter, then the synthetic workload.

  `:rest_for_one`, for the same reason `Caliper.Reporter` uses it: the workload
  processes hoist `Caliper.Handle` structs into their state at `init/1`, and a
  handle points straight at the storage the registrar owns. If the reporter is
  restarted its slabs are new, so anything holding a handle must be restarted
  too.
  """

  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    children = [
      {Demo.Metrics, reporter_opts()},
      Demo.Workload.Http,
      Demo.Workload.Jobs,
      Demo.Workload.Cache,
      Demo.Workload.Upstream,
      Demo.Workload.LLM
    ]

    Logger.info("caliper demo: Prometheus exposition on http://localhost:9568/metrics")
    Logger.info("caliper demo: OTLP push #{if otlp?(), do: "enabled", else: "disabled"}")

    Supervisor.start_link(children, strategy: :rest_for_one, name: Demo.Supervisor)
  end

  # `Demo.Metrics` declares both sinks. Passing `:sinks` here overrides that
  # declaration, which is how the demo stays runnable without the docker stack
  # (and against a Caliper checkout where the OTLP sink is not present).
  defp reporter_opts do
    if otlp?(), do: [], else: [sinks: [{Caliper.Sink.Prometheus, port: 9568}]]
  end

  defp otlp? do
    cond do
      System.get_env("OTLP") == "0" -> false
      "--no-otlp" in System.argv() -> false
      not Code.ensure_loaded?(Caliper.Sink.OTLP) -> false
      true -> true
    end
  end
end
