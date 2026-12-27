defmodule Caliper.MixProject do
  use Mix.Project

  @version "0.7.1"
  @source_url "https://github.com/nyo16/caliper"

  def project do
    [
      app: :caliper,
      version: @version,
      elixir: "~> 1.19",
      start_permanent: Mix.env() == :prod,
      elixirc_paths: elixirc_paths(Mix.env()),
      consolidate_protocols: Mix.env() != :test,
      deps: deps(),
      docs: docs(),
      package: package(),
      # `summary:` is required — a bare `test_coverage: [threshold: n]` is
      # silently ignored and you keep the 90% default.
      #
      # The floor is a RATCHET, not a target: set just below measured
      # coverage (71.7% at the time of writing) so the gate passes today and
      # only ever catches regressions. A gate that fails the day you add it
      # gets disabled the day after. Raise it as coverage improves; never
      # lower it to turn a red build green.
      test_coverage: [summary: [threshold: 70]],
      dialyzer: [
        plt_file: {:no_warn, "priv/plts/dialyzer.plt"},
        plt_add_apps: [:mix, :ex_unit],
        ignore_warnings: ".dialyzer_ignore.exs",
        # Every entry must be justified and still apply: a stale one means a
        # fixed upstream spec is silently masking a real warning.
        list_unused_filters: true
      ],
      description:
        "Fast, declarative telemetry metrics for the BEAM. One storage, many sinks: Prometheus, OTLP, StatsD, Kafka, Google Cloud Pub/Sub.",
      name: "Caliper",
      source_url: @source_url
    ]
  end

  def application do
    [
      # `:os_mon` is pulled in only for dev and test, so the host application
      # decides whether to run it; `Caliper.Integrations.System` documents the
      # one-line opt-in.
      extra_applications: [:logger, :inets, :ssl] ++ os_mon(Mix.env()),
      mod: {Caliper.Application, []}
    ]
  end

  defp os_mon(env) when env in [:dev, :test], do: [:os_mon]
  defp os_mon(_), do: []

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      # The only hard runtime dependency. 1.4 is required for `:telemetry.persist/0`,
      # which removes a per-event ETS copy of every handler record.
      {:telemetry, "~> 1.4"},

      # Optional: used only if present.
      {:plug, ">= 1.14.0", optional: true},
      {:bandit, ">= 1.0.0", optional: true},
      {:finch, ">= 0.18.0", optional: true},
      {:req, ">= 0.5.0", optional: true},
      {:ecto, ">= 3.10.0", optional: true},
      {:phoenix, ">= 1.7.0", optional: true},
      {:phoenix_live_view, ">= 0.20.0", optional: true},
      {:oban, ">= 2.15.0", optional: true},

      # Sink transports. Needed only by the sink that uses them, and neither
      # is on the observe path: both are called from that sink's own export
      # process, once per interval.
      {:brod, ">= 4.0.0", optional: true},
      {:pubsub_grpc, ">= 0.9.0", optional: true},
      {:huginn, ">= 0.6.2", optional: true},

      # AI/LLM. Each pins the release that stabilized the telemetry the
      # matching integration reads: req_llm 1.18 (V1 telemetry contract),
      # langchain 0.9 (`tools_count` rename + usage on `:stop`), nous 0.20
      # (`agent_name` rename + the model/tool_call spans).
      {:req_llm, ">= 1.18.0", optional: true},
      {:langchain, ">= 0.9.0", optional: true},
      {:nous, ">= 0.20.0", optional: true},

      # Dev/test only.
      {:cowboy_telemetry, "~> 0.4", only: [:dev, :test]},
      {:tesla, "~> 1.14", only: [:dev, :test]},
      # `runtime: false`: Swoosh's application start demands an HTTP client we
      # do not need. The integration only requires the modules to exist.
      {:swoosh, "~> 1.17", only: [:dev, :test], runtime: false},
      {:cachex, "~> 4.0", only: [:dev, :test]},
      {:nebulex, "~> 3.0", only: [:dev, :test]},
      {:redix, "~> 1.5", only: [:dev, :test]},
      {:benchee, "~> 1.3", only: [:dev, :test]},
      {:peep, "~> 4.0", only: [:dev, :test]},
      {:telemetry_metrics_prometheus_core, "~> 1.2", only: [:dev, :test]},
      {:telemetry_metrics, "~> 1.0", only: [:dev, :test]},
      {:broadway, "~> 1.3", only: [:dev, :test]},
      {:absinthe, "~> 1.7", only: [:dev, :test]},
      {:quantum, "~> 3.5", only: [:dev, :test]},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false},

      # Static analysis and supply-chain gates. `runtime: false`: these are
      # Mix tasks, never loaded by the library.
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      # Audits mix.lock against the GitHub advisory database; complements the
      # built-in `mix hex.audit`, which only reports package retirements.
      {:mix_audit, "~> 2.1", only: [:dev, :test], runtime: false}
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: extras(),
      # Copied to the same relative path they have in the repo, so a single
      # `docs/assets/…` reference in README.md resolves both on GitHub and on
      # HexDocs. Mapping them to a bare `assets` would break one or the other.
      assets: %{"docs/assets" => "docs/assets"},
      skip_undefined_reference_warnings_on: ["CHANGELOG.md"],
      # Named in the gRPC integration's prose because they are exactly what it
      # explains: `GRPC.Stub.call/6` is where the live span is wired in, and
      # the two `GRPC.Telemetry` functions are the dead emitters it does not
      # attach to. They live in an optional dependency and are `@doc false`
      # there, so ex_doc cannot link them and would warn on every build.
      skip_code_autolink_to: [
        "GRPC.Stub.call/6",
        "GRPC.Telemetry.client_span/3",
        "GRPC.Telemetry.server_span/5"
      ],
      groups_for_extras: [
        Guides: Path.wildcard("docs/*.md"),
        Integrations: Path.wildcard("docs/integrations/*.md")
      ],
      source_ref: "v#{@version}"
    ]
  end

  # `README.md`, `docs/README.md` and `docs/integrations/README.md` all derive
  # the same `readme.html`, so the index would collide with two of them and
  # `main: "readme"` would redirect to a page that does not exist. Name the
  # colliding ones explicitly; everything else keeps its basename.
  defp extras do
    renamed = %{
      "docs/README.md" => [title: "Documentation", filename: "documentation"],
      "docs/integrations/README.md" => [title: "Integrations", filename: "integrations"]
    }

    ["README.md", "CHANGELOG.md" | Path.wildcard("docs/**/*.md")]
    |> Enum.map(fn path ->
      case Map.fetch(renamed, path) do
        {:ok, opts} -> {String.to_atom(path), opts}
        :error -> path
      end
    end)
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "#{@source_url}/blob/master/CHANGELOG.md"
      },
      # Explicit, not the default set, and `priv/clickhouse` rather than
      # `priv`: `priv/plts/` holds Dialyzer artifacts that would otherwise
      # bloat the tarball by hundreds of megabytes. Dashboards are generated
      # into the consumer's project, not bundled here; the ClickHouse DDL is
      # bundled so the schema can be applied without running Elixir.
      files: ~w(lib priv/clickhouse .formatter.exs mix.exs README.md CHANGELOG.md LICENSE docs)
    ]
  end
end
