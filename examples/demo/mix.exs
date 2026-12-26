defmodule Demo.MixProject do
  use Mix.Project

  def project do
    [
      app: :demo,
      version: "0.1.0",
      elixir: "~> 1.17",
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
      {:req, "~> 0.7"}
    ]
  end
end
