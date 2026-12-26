defmodule Demo.MixProject do
  use Mix.Project

  def project do
    [
      app: :demo,
      version: "0.1.0",
      elixir: "~> 1.19",
      start_permanent: false,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger, :inets, :ssl],
      mod: {Demo.Application, []}
    ]
  end

  defp deps do
    [
      {:caliper, path: "../.."},
      # Bandit serves the Prometheus pull endpoint on its own port, so /metrics
      # stays reachable even when the application endpoint is saturated.
      {:bandit, "~> 1.0"},
      {:plug, "~> 1.14"},
      # Real outbound HTTP, so the client metrics are measured and not faked.
      {:req, "~> 0.7"},

      # The AI integrations declare `requires:`, so the modules must exist for
      # the metrics to build — even though `Demo.Workload.LLM` synthesises the
      # events rather than calling a provider. Depending on them here is also
      # the check that the declared version floors actually resolve.
      {:req_llm, "~> 1.33"},
      {:langchain, "~> 0.18"},
      {:nous, "~> 0.27"},

      # Transports for the Kafka and Pub/Sub sinks. Optional in Caliper, so the
      # demo has to ask for them explicitly.
      {:brod, "~> 4.7"},
      {:pubsub_grpc, "~> 0.9"}
    ]
  end
end
