defmodule Caliper.Integrations.Logger do
  @moduledoc """
  Log volume by level.

  Nothing in the Elixir metrics ecosystem exposes this, and it is the cheapest
  leading indicator a system has: `rate(log_events_total{level="error"}[5m])`
  turns every `Logger.error/1` anyone ever wrote into an alert, with no code
  changes anywhere.

  ## How

  `Logger` emits no telemetry — there is no event to attach to, at any version.
  The mechanism is an OTP `:logger` handler whose `log/2` does one map lookup
  and one `:counters.add/3`:

      :logger.add_handler(:caliper_log_counter, Caliper.Integrations.Logger.Handler, %{
        level: :all,
        filter_default: :log,
        filters: [],
        config: %{counters: ref}
      })

  `log/2` runs on the calling process, after the primary level check and the
  filters, and does no formatting, no allocation, no message send. Against what
  a logged event already costs — building the event map, running the default
  handler's filters, formatting, writing — it is noise. Discarded events never
  reach a handler at all, so a `Logger.debug/1` under `level: :info` costs
  exactly nothing.

  The handler is installed lazily, from the poller, and installation is
  idempotent.

  ## What the numbers mean

  Counts are **log events emitted at or above the configured level**, not lines:
  one multi-line exception report is one event. `config :logger, level: :info`
  makes `level="debug"` structurally zero. Errors and warnings are unaffected —
  nothing sane sets the primary level above `:notice`.

  By default OTP supervisor progress reports are excluded, matching what the
  default handler shows an operator. Set `exclude_progress: false` to count them.

  ## Options

    * `:poll_rate` — how often the counters are read, default 5 000 ms.
    * `:handler_id` — the `:logger` handler id, default `:caliper_log_counter`.
    * `:exclude_progress` — install `:logger_filters.progress/2`, default `true`.
    * `:domains` — also break down by the first element of `meta[:domain]`
      (`:otp`, `:sasl`, `:elixir`, `:undefined`), separating OTP crash reports
      from application logs. Default `false`; it multiplies the series count
      by four.
  """

  use Caliper.Integration, name: :logger, prefix: [:log]

  # RFC 5424 order. The handler maps a level to a slot; anything unrecognised
  # lands in the trailing slot rather than raising, because a raising `log/2`
  # gets the handler removed by `:logger` and the counter would silently die.
  @levels [:emergency, :alert, :critical, :error, :warning, :notice, :info, :debug]
  @domains [:otp, :sasl, :elixir, :undefined]

  @slots length(@levels) * length(@domains)
  @key {__MODULE__, :counters}

  option(:poll_rate, default: 5_000, doc: "Counter read interval in milliseconds.")
  option(:handler_id, default: :caliper_log_counter, doc: "The :logger handler id.")
  option(:exclude_progress, default: true, doc: "Skip OTP supervisor progress reports.")
  option(:domains, default: false, doc: "Break down by log domain as well as level.")

  poll every: Keyword.fetch!(opts, :poll_rate) do
    sum(:events,
      measure: {__MODULE__, :collect, [opts]},
      monotonic: true,
      tags: tags(opts),
      doc: "Log events emitted, by level. Counts events at or above the configured Logger level."
    )
  end

  @doc false
  def tags(opts) do
    if Keyword.fetch!(opts, :domains),
      do: [level: @levels, domain: @domains],
      else: [level: @levels]
  end

  @doc false
  @spec collect(keyword()) :: [{keyword(), non_neg_integer()}]
  def collect(opts) do
    ref = ensure_installed(opts)
    previous = previous_snapshot()
    current = read_all(ref)
    store_snapshot(current)

    current
    |> Enum.zip(previous)
    |> Enum.with_index()
    |> Enum.flat_map(fn {{now, before}, slot} ->
      delta = now - before
      if delta > 0, do: [{tags_for(slot, opts), delta}], else: []
    end)
  end

  defp tags_for(slot, opts) do
    level = Enum.at(@levels, div(slot, length(@domains)))
    domain = Enum.at(@domains, rem(slot, length(@domains)))

    if Keyword.fetch!(opts, :domains),
      do: [level: level, domain: domain],
      else: [level: level]
  end

  # Without the domain breakdown the four domain slots of a level collapse into
  # one series, so the deltas must be summed rather than emitted separately.
  # `Caliper.Store` adds for `:sum`, so emitting four rows for one tag tuple is
  # correct and cheaper than folding here.

  defp read_all(ref), do: Enum.map(1..@slots, &:counters.get(ref, &1))

  # One `:persistent_term` write per poll would trigger a global literal scan;
  # the previous snapshot lives in a second `:counters` array instead.
  defp store_snapshot(current) do
    ref = snapshot_ref()
    current |> Enum.with_index(1) |> Enum.each(fn {v, i} -> :counters.put(ref, i, v) end)
    :ok
  end

  defp snapshot_ref do
    case :persistent_term.get({__MODULE__, :snapshot}, nil) do
      nil ->
        ref = :counters.new(@slots, [])
        :persistent_term.put({__MODULE__, :snapshot}, ref)
        ref

      ref ->
        ref
    end
  end

  defp previous_snapshot, do: read_all(snapshot_ref())

  @doc """
  Installs the `:logger` handler if it is not already installed, and returns the
  counters reference. Idempotent, so it survives releases and hot upgrades.
  """
  @spec ensure_installed(keyword()) :: :counters.counters_ref()
  def ensure_installed(opts) do
    ref = counters()
    id = Keyword.fetch!(opts, :handler_id)

    config = %{
      level: :all,
      # Explicit rather than inherited: `filter_default: :stop` with no filters
      # would silently drop every event for this handler.
      filter_default: :log,
      filters: filters(opts),
      config: %{counters: ref}
    }

    case :logger.add_handler(id, __MODULE__.Handler, config) do
      :ok ->
        ref

      {:error, {:already_exist, _}} ->
        ref

      {:error, reason} ->
        raise "Caliper could not install its :logger handler: #{inspect(reason)}"
    end
  end

  defp filters(opts) do
    if Keyword.fetch!(opts, :exclude_progress),
      do: [progress: {&:logger_filters.progress/2, :stop}],
      else: []
  end

  @doc "Removes the handler. Mostly for tests."
  @spec uninstall(atom()) :: :ok
  def uninstall(handler_id \\ :caliper_log_counter) do
    _ = :logger.remove_handler(handler_id)
    :ok
  end

  @doc false
  def counters do
    case :persistent_term.get(@key, nil) do
      nil ->
        ref = :counters.new(@slots, [:write_concurrency])
        :persistent_term.put(@key, ref)
        ref

      ref ->
        ref
    end
  end

  # Generated clauses rather than two `Enum.find_index/2` scans: this runs on
  # the logging process for every event that gets past the primary level.
  for {level, li} <- Enum.with_index(@levels), {domain, di} <- Enum.with_index(@domains) do
    @doc false
    def slot(unquote(level), unquote(domain)), do: unquote(li * length(@domains) + di + 1)
  end

  for {level, li} <- Enum.with_index(@levels) do
    @doc false
    def slot(unquote(level), _domain), do: unquote(li * length(@domains) + length(@domains))
  end

  @doc false
  def slot(_level, _domain), do: @slots

  defmodule Handler do
    @moduledoc """
    The `:logger` handler. One map lookup and one atomic increment per event.

    Deliberately total: an unrecognised level or domain resolves to a fallback
    slot rather than raising, because `:logger` removes a handler whose `log/2`
    raises, which would silently stop the metric.
    """

    @doc false
    def log(%{level: level} = event, %{config: %{counters: ref}}) do
      domain =
        case event do
          %{meta: %{domain: [first | _]}} -> first
          _ -> :undefined
        end

      :counters.add(ref, Caliper.Integrations.Logger.slot(level, domain), 1)
    end

    def log(_event, _config), do: :ok

    @doc false
    # Keeps the counters ref out of `:logger.get_config/0` output.
    def filter_config(config), do: Map.delete(config, :config)
  end
end
