defmodule Caliper.Integrations.Nebulex do
  @moduledoc """
  Cache metrics for Nebulex: command latency and outcome from the command span,
  hit ratio and mutation volume from the statistics counters.

      integration Caliper.Integrations.Nebulex, caches: [MyApp.Cache]

  ## Which telemetry prefix

  Nebulex emits its command span under the cache's `:telemetry_prefix`, which
  defaults to the cache module underscored — `MyApp.Cache` becomes
  `[:my_app, :cache]` — and can be overridden in the cache's config. Reading
  that config needs the cache to be started, and metrics are built before
  anything else in the supervision tree, so this integration mirrors Nebulex's
  own derivation and accepts an explicit `:telemetry_prefix` for caches that
  override it. A mismatch is a silent no-op, so caches whose derived prefixes
  disagree raise at boot rather than quietly reporting nothing.

  Only `[:nebulex, :cache, :init]` has a fixed prefix.

  ## v2 and v3 are both supported, and the split is one declaration

  The two majors differ in ways that silently break a handler written for the
  other:

    * the command metadata key is `:function_name` in v2 and `:command` in v3;
    * v3 removed `Nebulex.Adapter.Stats`, the `stats: true` option and
      `dispatch_stats/1`; statistics now come from `info/2`;
    * v3 added `:deletions`, and redefined `:evictions` to include
      `:expirations`.

  Rather than branch per event — which would put a version check on the hot
  path and make the tag extractor depend on data it cannot trust — the major is
  resolved **once, when the integration is built**, from the `:version` option
  (`:v2` or `:v3`). Left unset it is detected from the modules actually loaded
  (`Nebulex.Adapter.Stats` exists only in v2), and a `:version` that disagrees
  with the loaded Nebulex raises at boot with the version it found. One
  extractor is compiled per event, exactly as for a single-version library.

  ## Error rate comes from `:result`, not from `:exception`

  A command that fails with `{:error, reason}` still completes: it emits
  `[prefix, :command, :stop]` with the error tuple as `:result`, and `:kind` /
  `:reason` are **absent** there. `[prefix, :command, :exception]` fires only
  on a raise, exit or throw. So `commands{status="error"}` is derived from the
  shape of `:result` on the `:stop` event, and `command_exceptions` is a
  separate family on the exception event. Adding them gives total failures.

  ## What is deliberately not tagged

    * **`:args`.** It holds the cache keys *and* the values being written —
      the documented example is `["key", "value", :put, 10_000, false, [...]]`.
      Unbounded and PII-bearing. Only `:command` / `:function_name`,
      `adapter_meta.cache` and `adapter_meta.name` are safe.
    * **`:result`.** Same reason: it carries cached values. It is reduced to a
      two-valued `status` tag here and never exported.
    * **`:extra_metadata`.** An arbitrary user map, per call.

  Note that `command: :execute` covers every query-shaped operation
  (`get_all`, `count_all`, `delete_all`, `stream`); the specific one lives in
  `:args`, so it is not broken out.

  ## Statistics are a side effect of telemetry

  Nebulex's counters are maintained by a handler attached to
  `[prefix, :command, :stop]`. Statistics are therefore zero whenever telemetry
  is off, and a call made with `telemetry: false` never reaches them — the span
  metrics and the polled counters will disagree by exactly those calls. The
  poller's own `info/2` and `count_all/0` calls are made with
  `telemetry: false` so that scraping does not show up as cache traffic.

  `:evictions` in v3 is a superset of `:expirations` (an expired key reaped on
  read bumps both, along with `:misses` and `:deletions`), so the two kinds of
  the `mutations` metric must not be summed. v2 has no `:deletions`.

  ## Options

    * `:caches` — cache modules to instrument (required)
    * `:telemetry_prefix` — shared event prefix, without the trailing `:command`
    * `:version` — `:v2` or `:v3`; detected from the loaded modules when unset
    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:poll_rate` — statistics poll interval in milliseconds, default `5_000`
    * `:max_series` — cardinality cap per command metric, default `500`
  """

  use Caliper.Integration,
    name: :nebulex,
    requires: Nebulex,
    prefix: [:nebulex],
    doc_options: [caches: [MyApp.Cache], version: :v3]

  require Logger

  # Nebulex is a dev/test dependency of Caliper itself; an application that does
  # not use it must still compile this module without a warning.
  @compile {:no_warn_undefined, Nebulex.Adapter.Stats}

  @state :caliper_nebulex_sampler

  # The adapter callbacks v3 dispatches through `Nebulex.Adapter.run_command/4`,
  # read off the `defcommand`/`defcommandp` declarations in `Nebulex.Cache.*`.
  # A closed domain, so the command metrics are dense.
  @v3_commands [
    :delete,
    :execute,
    :expire,
    :fetch,
    :fetch_or_store,
    :get_and_update,
    :get_or_store,
    :has_key?,
    :in_transaction?,
    :info,
    :put,
    :put_all,
    :register_event_listener,
    :stream,
    :take,
    :touch,
    :transaction,
    :ttl,
    :unregister_event_listener,
    :update,
    :update_counter
  ]

  option(:caches, required: true, doc: "Cache modules to instrument.")
  option(:telemetry_prefix, doc: "Shared event prefix, without the trailing :command.")
  option(:version, doc: "Nebulex major, :v2 or :v3. Detected when unset.")
  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:poll_rate, default: 5_000, doc: "Statistics poll interval in milliseconds.")
  option(:max_series, default: 500, doc: "Cardinality cap per command metric.")

  event telemetry_prefix(opts) ++ [:command, :stop] do
    tag(:cache, from: [:adapter_meta, :cache], values: Keyword.fetch!(opts, :caches))
    tag(:name, from: [:adapter_meta, :name], default: "default")
    tag(:command, from: command_key(opts), values: command_domain(opts))
    tag(:status, fun: &__MODULE__.status/1, values: [:ok, :error])

    counter(:commands,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Cache commands that completed, including those that returned {:error, _}."
    )

    histogram(:command_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time the adapter spent running a command."
    )
  end

  event telemetry_prefix(opts) ++ [:command, :exception] do
    tag(:cache, from: [:adapter_meta, :cache], values: Keyword.fetch!(opts, :caches))
    tag(:name, from: [:adapter_meta, :name], default: "default")
    tag(:command, from: command_key(opts), values: command_domain(opts))
    tag(:kind, values: [:error, :exit, :throw])

    counter(:command_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Cache commands that raised, exited or threw. Errors returned as {:error, _} are not here."
    )
  end

  # The one event with a fixed prefix. A cache that restarts re-emits it, which
  # is the cheapest possible signal that a supervision tree is flapping.
  event [:nebulex, :cache, :init] do
    tag(:cache, values: Keyword.fetch!(opts, :caches))

    counter(:cache_starts, doc: "Caches that started.")
  end

  poll every: Keyword.fetch!(opts, :poll_rate) do
    sum(:lookups,
      measure: {__MODULE__, :lookups, [Keyword.fetch!(opts, :caches), version(opts)]},
      monotonic: true,
      tags: [cache: Keyword.fetch!(opts, :caches), kind: ~w(hit miss)],
      doc: "Reads resolved against the cache. Hit ratio is hit / (hit + miss)."
    )

    sum(:mutations,
      measure: {__MODULE__, :mutations, [Keyword.fetch!(opts, :caches), version(opts)]},
      monotonic: true,
      tags: [
        cache: Keyword.fetch!(opts, :caches),
        kind: ~w(write update deletion eviction expiration)
      ],
      doc:
        "Entries written, updated and removed. Counts entries, not calls. " <>
          "Do not sum the kinds: an eviction already includes every expiration, " <>
          "and a deletion covers both."
    )

    gauge(:entries,
      measure: {__MODULE__, :entries, [Keyword.fetch!(opts, :caches), version(opts)]},
      tags: [cache: Keyword.fetch!(opts, :caches)],
      doc: "Entries held by the cache."
    )

    gauge(:memory,
      measure: {__MODULE__, :memory_bytes, [Keyword.fetch!(opts, :caches), version(opts)]},
      unit: :byte,
      tags: [cache: Keyword.fetch!(opts, :caches), kind: ~w(used total)],
      doc: "Memory the cache reports as used, and the ceiling it was configured with."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  @doc """
  Outcome of a finished command.

  An adapter failure is returned, not raised, so the `:stop` event carries
  `{:error, reason}` as its `:result` and no `:kind` at all.
  """
  @spec status(map()) :: :ok | :error
  def status(metadata)

  def status(%{result: {:error, _reason}}), do: :error
  def status(_metadata), do: :ok

  # ---------------------------------------------------------------------------
  # Measurements
  # ---------------------------------------------------------------------------

  @doc false
  @spec lookups([module()], :v2 | :v3) :: [{keyword(), number()}] | :skip
  def lookups(caches, version) do
    collect(caches, version, fn cache, stats ->
      [
        {[cache: cache, kind: "hit"], delta({cache, :hits}, stats, :hits)},
        {[cache: cache, kind: "miss"], delta({cache, :misses}, stats, :misses)}
      ]
    end)
  end

  @doc false
  @spec mutations([module()], :v2 | :v3) :: [{keyword(), number()}] | :skip
  def mutations(caches, version) do
    collect(caches, version, fn cache, stats ->
      [
        {[cache: cache, kind: "write"], delta({cache, :writes}, stats, :writes)},
        {[cache: cache, kind: "update"], delta({cache, :updates}, stats, :updates)},
        {[cache: cache, kind: "deletion"], delta({cache, :deletions}, stats, :deletions)},
        {[cache: cache, kind: "eviction"], delta({cache, :evictions}, stats, :evictions)},
        {[cache: cache, kind: "expiration"], delta({cache, :expirations}, stats, :expirations)}
      ]
    end)
  end

  @doc false
  @spec entries([module()], :v2 | :v3) :: [{keyword(), number()}] | :skip
  def entries(caches, version) do
    caches
    |> Enum.flat_map(fn cache ->
      case size(cache, version) do
        {:ok, count} when is_integer(count) -> [{[cache: cache], count}]
        _other -> []
      end
    end)
    |> results()
  end

  @doc false
  @spec memory_bytes([module()], :v2 | :v3) :: [{keyword(), number()}] | :skip
  def memory_bytes(caches, :v3) do
    caches
    |> Enum.flat_map(fn cache ->
      case info(cache, :memory) do
        {:ok, memory} when is_map(memory) ->
          for kind <- [:used, :total],
              value = Map.get(memory, kind),
              is_number(value),
              do: {[cache: cache, kind: Atom.to_string(kind)], value}

        _other ->
          []
      end
    end)
    |> results()
  end

  # v2's `%Nebulex.Stats{}` reports no memory at all, and there is no `info/2`
  # to ask. Reporting nothing beats reporting a zero that reads as an empty
  # cache.
  def memory_bytes(_caches, :v2), do: :skip

  # ---------------------------------------------------------------------------
  # Sampling
  # ---------------------------------------------------------------------------

  defp collect(caches, version, fun) do
    caches
    |> Enum.flat_map(fn cache ->
      case stats(cache, version) do
        {:ok, stats} -> Enum.reject(fun.(cache, stats), &(elem(&1, 1) == :skip))
        :error -> []
      end
    end)
    |> results()
  end

  defp results([]), do: :skip
  defp results(results), do: results

  defp stats(cache, :v3) do
    case info(cache, :stats) do
      {:ok, stats} when is_map(stats) -> {:ok, stats}
      {:error, reason} -> warn_once(cache, reason)
      _other -> :error
    end
  end

  defp stats(cache, :v2) do
    case cache.stats() do
      %{measurements: measurements} when is_map(measurements) -> {:ok, measurements}
      # v2 returns nil when the cache was started without `stats: true`.
      nil -> warn_once(cache, :stats_disabled)
      _other -> :error
    end
  end

  # `telemetry: false` keeps the poller out of its own command metrics: without
  # it every scrape would record a `command="info"` call that no user made.
  defp info(cache, spec), do: cache.info(spec, telemetry: false)

  defp size(cache, :v3), do: cache.count_all([], telemetry: false)

  defp size(cache, :v2) do
    case cache.size() do
      count when is_integer(count) -> {:ok, count}
      other -> other
    end
  end

  # ---------------------------------------------------------------------------
  # Delta state
  # ---------------------------------------------------------------------------
  #
  # The statistics are Erlang `:counters` running since the cache started and
  # are exported as Prometheus counters, so the poller feeds the difference
  # between samples; storage adds for a `:sum`. The baseline lives in a lazily
  # created ETS table owned by the poller — never `:persistent_term`, whose
  # writes scan every process heap in the VM.

  # A key absent from the map is a measurement this major does not report
  # (v2 has no `:deletions`), which is different from a counter sitting at zero.
  defp delta(key, stats, measurement) do
    case Map.get(stats, measurement) do
      nil -> :skip
      current -> delta(key, current)
    end
  end

  defp delta(key, current) do
    table = table()

    case :ets.lookup_element(table, key, 2, nil) do
      nil ->
        # The first poll only establishes the baseline: emitting the
        # since-start total would be one spike in every rate() over the
        # reporter's first interval.
        :ets.insert(table, {key, current})
        :skip

      previous ->
        :ets.insert(table, {key, current})

        # A restarted cache starts counting from zero again.
        if current >= previous, do: current - previous, else: current
    end
  end

  defp table do
    :ets.new(@state, [:named_table, :public, :set, write_concurrency: :auto])
  rescue
    ArgumentError -> @state
  end

  defp warn_once(cache, reason) do
    if :ets.insert_new(table(), {{:warned, cache}, reason}) do
      Logger.warning(
        "Caliper cannot read Nebulex statistics for #{inspect(cache)}: " <>
          "#{inspect(reason)}. #{hint(reason)}"
      )
    end

    :error
  end

  defp hint(:stats_disabled),
    do: "Nebulex v2 collects statistics only when the cache is configured with `stats: true`."

  defp hint(_reason), do: ""

  # ---------------------------------------------------------------------------
  # Version split
  # ---------------------------------------------------------------------------

  defp command_key(opts) do
    case version(opts) do
      :v3 -> :command
      :v2 -> :function_name
    end
  end

  # v3's commands are the adapter callbacks, a closed set taken from source.
  # v2's `:function_name` is the public cache function, whose set this has not
  # verified against v2's source, so it stays dynamic and is bounded by
  # `:max_series` instead of by a domain that might be wrong.
  defp command_domain(opts) do
    case version(opts) do
      :v3 -> @v3_commands
      :v2 -> :dynamic
    end
  end

  defp version(opts) do
    case Keyword.get(opts, :version) do
      nil ->
        detected_version()

      version when version in [:v2, :v3] ->
        check_version!(version)

      other ->
        raise ArgumentError,
              "#{inspect(__MODULE__)} :version must be :v2 or :v3, got: #{inspect(other)}"
    end
  end

  # `Nebulex.Adapter.Stats` is the behaviour v3 removed when it replaced the
  # stats API with `info/2`, so its presence is the major.
  defp detected_version do
    if Code.ensure_loaded?(Nebulex.Adapter.Stats), do: :v2, else: :v3
  end

  defp check_version!(version) do
    case {version, detected_version()} do
      {same, same} ->
        version

      {declared, found} ->
        raise ArgumentError, """
        #{inspect(__MODULE__)} was declared with version: #{inspect(declared)}, but the \
        Nebulex in this build is #{inspect(found)}.

        The two majors use different command metadata (:command in v3, :function_name in v2) \
        and different statistics APIs (info/2 in v3, stats/0 in v2), so the wrong setting \
        reports nothing rather than failing. Drop the :version option to use the detected \
        major.
        """
    end
  end

  defp telemetry_prefix(opts) do
    case Keyword.get(opts, :telemetry_prefix) do
      nil -> derive_prefix(Keyword.fetch!(opts, :caches))
      prefix -> List.wrap(prefix)
    end
  end

  defp derive_prefix(caches) do
    caches
    |> List.wrap()
    |> Enum.map(&{&1, default_prefix(&1)})
    |> Enum.uniq_by(&elem(&1, 1))
    |> case do
      [{_cache, prefix}] -> prefix
      conflicting -> raise ArgumentError, conflict_message(conflicting)
    end
  end

  # `Nebulex.Telemetry.default_prefix/1`, reproduced so that building the
  # metrics does not require the cache to be started.
  # One atom per segment of a cache module name, at boot. See the matching
  # note in `Caliper.Integrations.Ecto`.
  defp default_prefix(cache) do
    cache
    |> Module.split()
    # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
    |> Enum.map(&(&1 |> Macro.underscore() |> String.to_atom()))
  end

  defp conflict_message(conflicting) do
    listed =
      Enum.map_join(conflicting, "\n", fn {cache, prefix} ->
        "  * #{inspect(cache)} emits #{inspect(prefix ++ [:command, :stop])}"
      end)

    """
    Caliper.Integrations.Nebulex was given caches that emit different telemetry events:

    #{listed}

    One metric family can only be sourced from one event. Either give the caches a
    shared prefix:

        config :my_app, MyApp.Cache, telemetry_prefix: [:my_app, :cache]
        integration Caliper.Integrations.Nebulex, caches: [...], telemetry_prefix: [:my_app, :cache]

    or add the integration once per cache, each with its own metric prefix:

        integration Caliper.Integrations.Nebulex, caches: [MyApp.Cache]
        integration Caliper.Integrations.Nebulex, caches: [MyApp.Sessions], prefix: [:sessions]
    """
  end
end
