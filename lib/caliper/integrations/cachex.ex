defmodule Caliper.Integrations.Cachex do
  @moduledoc """
  Cache metrics for Cachex: hit ratio, mutation volume, operation mix, entry
  count and memory footprint.

      integration Caliper.Integrations.Cachex, caches: [:my_cache]

  ## Polled, because Cachex emits nothing

  Cachex has never called `:telemetry.execute/3` — not in v3, not in v4.1. The
  upstream request is seven years old and was closed with "it can be done with a
  hook already" ([whitfin/cachex#231](https://github.com/whitfin/cachex/issues/231)),
  and the dependency list still has no `:telemetry` in it. There is no event to
  attach to, so this integration is a poller over `Cachex.stats/2`,
  `Cachex.size/2` and `Cachex.inspect/3`, and nothing here goes through
  `Caliper.Handler`.

  ## Statistics must be switched on, and the switch moved in v4

      # v3
      Cachex.start_link(:my_cache, stats: true)

      # v4 — :stats was removed in favour of naming the hook
      import Cachex.Spec
      Cachex.start_link(:my_cache, hooks: [hook(module: Cachex.Stats)])

  Statistics are kept by a post-hook GenServer. Without it `Cachex.stats/2`
  returns `{:error, :stats_disabled}` and every counter below is unavailable.
  That is not an error worth crashing a metrics poller over: the affected cache
  is skipped, a warning naming the fix for the *installed* major version is
  logged once per cache, and the gauges that do not need the hook (`entries`,
  `memory_bytes`, `expired_entries`) keep reporting.

  ## What is deliberately not exported

    * **`:hit_rate` / `:miss_rate`.** Cachex computes them at read time over the
      whole lifetime of the cache, so they are since-boot averages, not rates.
      Exporting an average as a gauge makes `rate()` meaningless. `lookups` is
      exported as a counter instead and the backend divides:
      `kind="hit" / (kind="hit" + kind="miss")` over whatever window is asked
      for.

    * **`:invocations`.** Keyed by the custom command atoms the user attached at
      `start_link/2` — user-defined, therefore unbounded. `:calls` is keyed by
      the public action set, which is closed, so that one is safe and is
      exported with an enumerated `operation` domain.

    * **`Cachex.inspect(cache, {:expired, :keys})`.** It returns the keys
      themselves. `{:expired, :count}` answers the same question with a number.

  The shape of the `Cachex.stats/2` map is documented as *not* part of the
  public API, and its keys are sparse — absent until the first matching
  operation — so every read here is a key-by-key `Map.get(stats, key, 0)`
  rather than a struct match or a destructuring pattern.

  ## Counters are cumulative, so the poller feeds deltas

  Every stats counter is a running total since the cache started, and all of
  them are exported as Prometheus counters, so the poller records the delta
  between samples (storage adds for a `:sum`) exactly as
  `Caliper.Integrations.Beam` does for `garbage_collections`. The first poll
  only establishes the baseline: emitting the since-start total would be one
  enormous spike in every `rate()` over the reporter's first interval.

  ## Caveats worth knowing before reading a dashboard

    * `:expirations` is incremented by `Cachex.purge/2` only. Entries reaped by
      the janitor, or dropped lazily on read, are **not** counted. The
      `expired_entries` gauge — expired but not yet reaped — is the only
      visibility into TTL churn, so watch that rather than the counter.
    * `:writes` counts *entries*, not calls: `put_many/3` adds one per pair.
    * Failed calls are dropped by the hook entirely, so there is no error
      counter to export and failure volume is invisible from statistics.
    * In a distributed v4 cache (one started with a `:router`), both
      `Cachex.stats/2` and `Cachex.inspect/3` are node-local: they describe
      this node's shard, never the whole cache.
    * The hook is asynchronous, so a scrape taken immediately after a write
      burst can read a count that is a few operations stale.
    * The hook counts every action, and Cachex has no per-call way to opt out,
      so this poller's own `Cachex.size/2` and `Cachex.inspect/3` calls appear
      in `calls{operation="size"}` and `calls{operation="inspect"}` at exactly
      the poll rate. They do not touch `lookups` or `mutations`.

  ## Options

    * `:caches` — Cachex cache names to poll (required)
    * `:poll_rate` — poll interval in milliseconds, default `5_000`
  """

  use Caliper.Integration,
    name: :cachex,
    requires: Cachex,
    prefix: [:cachex],
    doc_options: [caches: [:my_cache]]

  require Logger

  # Cachex is a dev/test dependency of Caliper itself, so an application that
  # does not use it must still compile this module without a warning.
  # `requires:` is what turns its absence into one clear error at boot.
  @compile {:no_warn_undefined, Cachex}

  @state :caliper_cachex_sampler

  # The public action set of `Cachex.Stats`, which is closed: an enumerated
  # domain makes `calls` a dense slab (no ETS on the write path) and caps the
  # cardinality by construction. `:invocations`, whose keys are user-defined,
  # is not exported for exactly the opposite reason.
  @operations [
    :clear,
    :decr,
    :del,
    :empty?,
    :exists?,
    :expire,
    :expire_at,
    :export,
    :fetch,
    :get,
    :get_and_update,
    :import,
    :incr,
    :inspect,
    :invoke,
    :keys,
    :persist,
    :prune,
    :purge,
    :put,
    :put_many,
    :refresh,
    :reset,
    :restore,
    :save,
    :size,
    :stream,
    :take,
    :touch,
    :transaction,
    :ttl,
    :update,
    :warm
  ]

  option(:caches, required: true, doc: "Cachex cache names to poll.")
  option(:poll_rate, default: 5_000, doc: "Poll interval in milliseconds.")

  poll every: Keyword.fetch!(opts, :poll_rate) do
    sum(:lookups,
      measure: {__MODULE__, :lookups, [Keyword.fetch!(opts, :caches)]},
      monotonic: true,
      tags: [cache: Keyword.fetch!(opts, :caches), kind: ~w(hit miss)],
      doc: "Reads resolved against the cache. Hit ratio is hit / (hit + miss)."
    )

    sum(:mutations,
      measure: {__MODULE__, :mutations, [Keyword.fetch!(opts, :caches)]},
      monotonic: true,
      tags: [
        cache: Keyword.fetch!(opts, :caches),
        kind: ~w(write update eviction expiration)
      ],
      doc:
        "Entries written, updated, removed and purged. " <>
          "Counts entries, not calls: put_many adds one write per pair, and " <>
          "expirations counts only explicit purges, never janitor or lazy TTL reaping."
    )

    sum(:calls,
      measure: {__MODULE__, :calls, [Keyword.fetch!(opts, :caches)]},
      monotonic: true,
      tags: [cache: Keyword.fetch!(opts, :caches), operation: @operations],
      doc: "Successful calls to the cache, by public action."
    )

    gauge(:entries,
      measure: {__MODULE__, :entries, [Keyword.fetch!(opts, :caches)]},
      tags: [cache: Keyword.fetch!(opts, :caches)],
      doc: "Entries held, including expired entries that have not been reaped yet."
    )

    gauge(:expired_entries,
      measure: {__MODULE__, :expired_entries, [Keyword.fetch!(opts, :caches)]},
      tags: [cache: Keyword.fetch!(opts, :caches)],
      doc: "Entries past their TTL that the janitor has not reaped yet."
    )

    gauge(:memory,
      measure: {__MODULE__, :memory_bytes, [Keyword.fetch!(opts, :caches)]},
      unit: :byte,
      tags: [cache: Keyword.fetch!(opts, :caches)],
      doc: "Approximate footprint of the cache table."
    )
  end

  # ---------------------------------------------------------------------------
  # Measurements
  # ---------------------------------------------------------------------------

  @doc false
  @spec lookups([Cachex.t()]) :: [{keyword(), number()}] | :skip
  def lookups(caches) do
    collect(caches, fn cache, stats ->
      [
        {[cache: cache, kind: "hit"], delta({cache, :hits}, stat(stats, :hits))},
        {[cache: cache, kind: "miss"], delta({cache, :misses}, stat(stats, :misses))}
      ]
    end)
  end

  @doc false
  @spec mutations([Cachex.t()]) :: [{keyword(), number()}] | :skip
  def mutations(caches) do
    collect(caches, fn cache, stats ->
      [
        {[cache: cache, kind: "write"], delta({cache, :writes}, stat(stats, :writes))},
        {[cache: cache, kind: "update"], delta({cache, :updates}, stat(stats, :updates))},
        {[cache: cache, kind: "eviction"], delta({cache, :evictions}, stat(stats, :evictions))},
        {[cache: cache, kind: "expiration"],
         delta({cache, :expirations}, stat(stats, :expirations))}
      ]
    end)
  end

  @doc false
  @spec calls([Cachex.t()]) :: [{keyword(), number()}] | :skip
  def calls(caches) do
    collect(caches, fn cache, stats ->
      # Iterating the declared domain rather than the map's keys is what makes
      # the first poll a real baseline: `:calls` is as sparse as the rest of
      # the map, so an action first seen at count 50 would otherwise prime at
      # 50 and silently swallow those fifty calls.
      calls = Map.get(stats, :calls, %{})

      for operation <- @operations do
        {[cache: cache, operation: operation],
         delta({cache, {:call, operation}}, Map.get(calls, operation, 0))}
      end
    end)
  end

  @doc false
  @spec entries([Cachex.t()]) :: [{keyword(), number()}] | :skip
  def entries(caches), do: gauges(caches, &Cachex.size/1)

  @doc false
  @spec expired_entries([Cachex.t()]) :: [{keyword(), number()}] | :skip
  def expired_entries(caches), do: gauges(caches, &Cachex.inspect(&1, {:expired, :count}))

  @doc false
  @spec memory_bytes([Cachex.t()]) :: [{keyword(), number()}] | :skip
  def memory_bytes(caches), do: gauges(caches, &Cachex.inspect(&1, {:memory, :bytes}))

  # ---------------------------------------------------------------------------
  # Sampling
  # ---------------------------------------------------------------------------

  defp collect(caches, fun) do
    caches
    |> Enum.flat_map(fn cache ->
      case stats(cache) do
        {:ok, stats} -> Enum.reject(fun.(cache, stats), &(elem(&1, 1) == :skip))
        :error -> []
      end
    end)
    |> results()
  end

  defp gauges(caches, fun) do
    caches
    |> Enum.flat_map(fn cache ->
      case fun.(cache) do
        {:ok, value} when is_number(value) -> [{[cache: cache], value}]
        _error -> []
      end
    end)
    |> results()
  end

  # Nothing readable this round — a cache that has not started yet, or one
  # without the statistics hook. Recording nothing is right: a zero would read
  # as "no traffic" on a dashboard rather than "no data".
  defp results([]), do: :skip
  defp results(results), do: results

  # The map is sparse: every key is absent until the first operation that would
  # have incremented it, and its shape is explicitly not public API.
  #
  # Not named `counter/2`: `use Caliper.Integration` imports a `counter/2`
  # macro, and a private function of the same name shadows it silently.
  defp stat(stats, key), do: Map.get(stats, key, 0)

  defp stats(cache) do
    case Cachex.stats(cache) do
      {:ok, stats} when is_map(stats) -> {:ok, stats}
      {:error, reason} -> warn_once(cache, reason)
    end
  end

  # ---------------------------------------------------------------------------
  # Delta state
  # ---------------------------------------------------------------------------
  #
  # Same shape as the sampler in `Caliper.Integrations.Beam`, in ETS rather than
  # `:atomics` because the key space — cache by counter, plus one slot per
  # public action — is only known once the caches have been named and the first
  # `:calls` map has been read. The table is created by the poller process on
  # first use and dies with it, which re-primes the baselines; that is the same
  # trade `Caliper.Integrations.Plug` makes for its route cache.

  defp delta(key, current) do
    table = table()

    case :ets.lookup_element(table, key, 2, nil) do
      nil ->
        :ets.insert(table, {key, current})
        :skip

      previous ->
        :ets.insert(table, {key, current})

        # A restarted cache starts counting from zero again. The new value is
        # the delta; subtracting would push a monotonic counter backwards.
        if current >= previous, do: current - previous, else: current
    end
  end

  defp table do
    :ets.new(@state, [:named_table, :public, :set, write_concurrency: :auto])
  rescue
    # Already created by an earlier poll, or by another reporter.
    ArgumentError -> @state
  end

  # ---------------------------------------------------------------------------
  # Degradation
  # ---------------------------------------------------------------------------

  defp warn_once(cache, reason) do
    if :ets.insert_new(table(), {{:warned, cache}, reason}) do
      Logger.warning(
        "Caliper cannot read Cachex statistics for #{inspect(cache)}: " <>
          "#{inspect(reason)}. #{hint(reason)}"
      )
    end

    :error
  end

  defp hint(:stats_disabled), do: enable_hint(major_version())

  defp hint(:no_cache),
    do: "The cache is not running; check the names passed to :caches."

  defp hint(_reason), do: ""

  defp enable_hint(major) when major >= 4 do
    "Cachex v#{major} removed the :stats option in favour of naming the hook: " <>
      "`import Cachex.Spec` then " <>
      "`Cachex.start_link(name, hooks: [hook(module: Cachex.Stats)])`."
  end

  defp enable_hint(major) do
    "Cachex v#{major}: start the cache with `Cachex.start_link(name, stats: true)`."
  end

  # The option that enables statistics is different in v3 and v4, so the
  # warning has to name the one the operator can actually act on.
  defp major_version do
    with vsn when vsn != nil <- Application.spec(:cachex, :vsn),
         {major, _rest} <- Integer.parse(List.to_string(vsn)) do
      major
    else
      _ -> 4
    end
  end
end
