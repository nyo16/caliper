defmodule Caliper.Integrations.Ecto do
  @moduledoc """
  Query metrics from Ecto's `[..., :query]` telemetry event.

      integration Caliper.Integrations.Ecto, repos: [MyApp.Repo]

  ## Which telemetry prefix

  Ecto emits query events under the repo's `:telemetry_prefix`, which defaults
  to the repo module underscored (`MyApp.Repo` -> `[:my_app, :repo]`) and can
  be overridden in the repo's config. Reading that config needs the repo to be
  started, and metrics are built before anything else in the supervision tree,
  so this integration mirrors Ecto's documented default and accepts an explicit
  `:telemetry_prefix` for repos that override it. Nothing is guessed at
  runtime and nothing is re-derived per query.

  ## Several repos

  All repos are covered by one set of metrics, told apart by the `repo` tag.
  That requires them to share one telemetry prefix, which is one line of repo
  config:

      config :my_app, MyApp.Repo, telemetry_prefix: [:my_app, :ecto]
      config :my_app, MyApp.ReplicaRepo, telemetry_prefix: [:my_app, :ecto]

      integration Caliper.Integrations.Ecto,
        repos: [MyApp.Repo, MyApp.ReplicaRepo],
        telemetry_prefix: [:my_app, :ecto]

  The alternative is to add the integration once per repo with a distinct
  metric `prefix:`, which gives each repo its own metric family.

  prom_ex instead attaches a handler to every repo's event that re-emits it
  under a private event name, so each query pays for a second telemetry
  dispatch and two extra maps. A metric family can only be sourced from one
  event, and paying per query to work around that is the wrong trade.

  ## Options

    * `:repos` — repo modules (required)
    * `:telemetry_prefix` — event prefix, without the trailing `:query`
    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:drop_sources` — sources never recorded, default `["schema_migrations"]`
    * `:max_series` — cardinality cap per metric, default `1_000`
  """

  use Caliper.Integration,
    name: :ecto,
    requires: Ecto,
    prefix: [:ecto],
    doc_options: [repos: [MyApp.Repo]]

  option(:repos, required: true, doc: "Repo modules to instrument.")
  option(:telemetry_prefix, doc: "Shared event prefix, without the trailing :query.")
  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:drop_sources, default: ["schema_migrations"], doc: "Sources never recorded.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")

  event telemetry_prefix(opts) ++ [:query] do
    # Migrations run a handful of queries at boot against a table nobody
    # dashboards, and they would otherwise mint a series per repo.
    drop(drop_source(opts))

    tag(:repo)
    tag(:source, default: "none")
    tag(:command, fun: &__MODULE__.command/1)

    counter(:queries,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Queries executed."
    )

    histogram(:query_duration,
      measure: :query_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time the database spent executing the query."
    )

    histogram(:queue_duration,
      measure: :queue_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent waiting to check out a connection from the pool."
    )

    histogram(:decode_duration,
      measure: :decode_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent decoding the rows the database returned."
    )

    histogram(:idle_duration,
      measure: :idle_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time the connection sat idle before being checked out."
    )

    histogram(:total_duration,
      measure: :total_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Queue, query and decode time together."
    )
  end

  @doc "The SQL command of a finished query, derived from its result."
  @spec command(map()) :: atom()
  def command(metadata)

  def command(%{result: {:ok, %{command: command}}}) when is_atom(command) and command != nil,
    do: command

  def command(%{result: {:error, _reason}}), do: :error
  def command(_metadata), do: :unknown

  # Built once, at boot.
  defp drop_source(opts) do
    case Keyword.fetch!(opts, :drop_sources) do
      [] -> fn _metadata -> false end
      sources -> fn metadata -> Map.get(metadata, :source) in sources end
    end
  end

  defp telemetry_prefix(opts) do
    case Keyword.get(opts, :telemetry_prefix) do
      nil -> derive_prefix(Keyword.fetch!(opts, :repos))
      prefix -> List.wrap(prefix)
    end
  end

  defp derive_prefix(repos) do
    repos
    |> List.wrap()
    |> Enum.map(&{&1, default_prefix(&1)})
    |> Enum.uniq_by(&elem(&1, 1))
    |> case do
      [{_repo, prefix}] ->
        prefix

      conflicting ->
        raise ArgumentError, conflict_message(conflicting)
    end
  end

  # `to_atom/1`, not `to_existing_atom/1`: the segments of a repo's module
  # name need not already exist as lowercase atoms (`MyApp.Repo` → `:my_app`,
  # `:repo`). The input is a repo module from config — a handful of atoms, at
  # boot, never from a request.
  defp default_prefix(repo) do
    repo
    |> Module.split()
    # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
    |> Enum.map(&(&1 |> Macro.underscore() |> String.to_atom()))
  end

  defp conflict_message(conflicting) do
    listed =
      Enum.map_join(conflicting, "\n", fn {repo, prefix} ->
        "  * #{inspect(repo)} emits #{inspect(prefix ++ [:query])}"
      end)

    """
    Caliper.Integrations.Ecto was given repos that emit different telemetry events:

    #{listed}

    One metric family can only be sourced from one event. Either give the repos a
    shared prefix:

        config :my_app, SomeRepo, telemetry_prefix: [:my_app, :ecto]
        integration Caliper.Integrations.Ecto, repos: [...], telemetry_prefix: [:my_app, :ecto]

    or add the integration once per repo, each with its own metric prefix:

        integration Caliper.Integrations.Ecto, repos: [MyApp.Repo]
        integration Caliper.Integrations.Ecto, repos: [MyApp.ReplicaRepo], prefix: [:my_app, :replica]
    """
  end
end
