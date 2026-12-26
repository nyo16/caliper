defmodule Caliper.Integrations.DBConnection do
  @moduledoc """
  Connection-pool saturation for every `DBConnection`-backed pool: Postgrex,
  MyXQL, Tds, Exqlite, and anything else built on it.

  Ecto's query telemetry already tells you how long a query *took*, including
  its `queue_time`. What it cannot tell you is how close the pool is to being
  exhausted **right now**, because a pool with zero free connections and a
  queue of waiters still reports healthy query times until the moment it does
  not. `DBConnection.get_connection_metrics/1` is the only way to see it, and
  nothing in the Elixir metrics ecosystem exports it.

  Pair `db_connection_ready` with Ecto's `queue_duration`: rising queue time
  while ready connections sit at zero is pool exhaustion; rising queue time
  with free connections is a slow database.

  ## Options

    * `:repos` — Ecto repos to poll. Their pool name is derived from the repo.
    * `:pools` — explicit pool names or pids, for non-Ecto `DBConnection` users.
    * `:poll_rate` — default 5 000 ms.

  At least one of `:repos` or `:pools` is required.

  ## Availability

  `get_connection_metrics/1` was added in `db_connection` 2.6. On an older
  version, or for a pool that is not running, the poller returns `:skip` rather
  than raising — a metrics library must not take down an application because a
  repo is still starting.
  """

  use Caliper.Integration,
    name: :db_pool,
    requires: DBConnection,
    prefix: [:db_pool],
    doc_options: [repos: [MyApp.Repo]]

  # `DBConnection` is an optional dependency; `requires:` already turns its
  # absence into a clear boot error, so the compile-time reference is expected
  # to dangle in an application that does not use it.
  @compile {:no_warn_undefined, DBConnection}

  option(:repos, default: [], doc: "Ecto repos whose pools to poll.")
  option(:pools, default: [], doc: "Explicit DBConnection pool names or pids.")
  option(:poll_rate, default: 5_000, doc: "Poll interval in milliseconds.")

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:ready_connections,
      measure: {__MODULE__, :ready, [opts]},
      tags: [:pool],
      doc: "Connections idle and available for checkout. Zero means the pool is saturated."
    )

    gauge(:checkout_queue_length,
      measure: {__MODULE__, :queue_length, [opts]},
      tags: [:pool],
      doc: "Processes waiting for a connection."
    )

    gauge(:checkout_queue_wait_seconds,
      measure: {__MODULE__, :queue_wait, [opts]},
      unit: {:native, :second},
      tags: [:pool],
      doc: "Age of the oldest waiter in the checkout queue."
    )
  end

  # ---------------------------------------------------------------------------

  @doc false
  def ready(opts), do: collect(opts, :ready_conn_count)

  @doc false
  def queue_length(opts), do: collect(opts, :checkout_queue_length)

  @doc false
  def queue_wait(opts), do: collect(opts, :checkout_queue_wait_time)

  defp collect(opts, key) do
    case pools(opts) do
      [] ->
        :skip

      pools ->
        Enum.flat_map(pools, fn {label, pool} ->
          case metrics(pool) do
            nil -> []
            list -> [{[pool: label], Enum.reduce(list, 0, &(&2 + Map.get(&1, key, 0)))}]
          end
        end)
    end
  end

  # `get_connection_metrics/1` returns one map per pool *shard*; a pool with
  # `pool_size: 10` and multiple queues reports several. Summing them is the
  # number an operator reasons about.
  defp metrics(pool) do
    if function_exported?(DBConnection, :get_connection_metrics, 1) do
      DBConnection.get_connection_metrics(pool)
    end
  rescue
    _ -> nil
  catch
    :exit, _ -> nil
  end

  defp pools(opts) do
    repos =
      for repo <- Keyword.fetch!(opts, :repos),
          pool = repo_pool(repo),
          do: {short_name(repo), pool}

    explicit = for pool <- Keyword.fetch!(opts, :pools), do: {short_name(pool), pool}

    repos ++ explicit
  end

  # Ecto names the DBConnection pool after the repo's adapter process, which is
  # what `Ecto.Repo.get_dynamic_repo/0` resolves to at runtime. Reaching through
  # the repo keeps the user's configuration as the single source of truth.
  defp repo_pool(repo) do
    with true <- Code.ensure_loaded?(repo),
         true <- function_exported?(repo, :config, 0),
         pid when is_pid(pid) or is_atom(pid) <- Process.whereis(repo) do
      repo
    else
      _ -> nil
    end
  end

  defp short_name(name) when is_atom(name) do
    case Atom.to_string(name) do
      "Elixir." <> rest -> rest
      other -> other
    end
  end

  defp short_name(other), do: inspect(other)
end
