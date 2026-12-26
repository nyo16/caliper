defmodule Caliper.Handler do
  @moduledoc """
  The `:telemetry` bridge: one handler per event name, resolved at attach time.

  Three structural choices, each of which is a measured cost in the libraries
  this replaces:

    * **One handler per event, not per metric.** `telemetry_metrics_prometheus_core`
      attaches one handler per *metric*, so ten metrics on `[:phoenix, :endpoint, :stop]`
      means ten handler invocations, ten `try` frames and ten `tag_values` calls
      per request.

    * **`:telemetry.persist/0` after attaching.** Without it, every
      `:telemetry.execute/3` does an ETS lookup on a `duplicate_bag` that copies
      every handler record — *including this module's whole config* — onto the
      caller's heap. With it, dispatch is a `:persistent_term` read plus a map
      lookup, and copies nothing.

    * **Shared tag extraction.** Metrics on one event that declare the same tag
      spec share one extractor; `tag_idx` points at the shared result. Six
      metrics on one event compute their tags once, not six times.
  """

  require Record

  alias Caliper.Store

  Record.defrecord(:hconf, [:plan_name, :tag_fns, :entries])
  Record.defrecord(:entry, [:metric, :tag_idx, :measure, :keep, :counter?])

  @doc """
  Attaches one handler per distinct event name and persists the handler table.

  `:telemetry.persist/0` makes subsequent attach/detach expensive (each triggers
  a global `:persistent_term` write), so it is called exactly once, after all
  attaches, at boot.
  """
  @spec attach(atom(), [Caliper.Metric.t()]) :: :ok
  def attach(name, metrics) do
    # Fetched only to fail fast at boot if the plan was never stored; the
    # handler reads it per event rather than carrying a copy.
    _ = Caliper.Plan.fetch!(name)

    metrics
    |> Enum.filter(& &1.event)
    |> Enum.group_by(& &1.event)
    |> Enum.each(fn {event, event_metrics} ->
      :ok =
        :telemetry.attach(
          {__MODULE__, name, event},
          event,
          &__MODULE__.handle/4,
          build_config(name, event_metrics)
        )
    end)

    :telemetry.persist()
    :ok
  end

  @spec detach(atom()) :: :ok
  def detach(name) do
    for %{id: {__MODULE__, ^name, _event} = id} <- :telemetry.list_handlers([]) do
      :telemetry.detach(id)
    end

    :ok
  end

  defp build_config(name, metrics) do
    # Metrics sharing a tag spec share an extractor and a result slot.
    specs = metrics |> Enum.map(& &1.tag_source) |> Enum.uniq()
    tag_fns = specs |> Enum.map(&Caliper.Tags.compile/1) |> List.to_tuple()

    entries =
      Enum.map(metrics, fn metric ->
        entry(
          metric: metric,
          tag_idx: Enum.find_index(specs, &(&1 == metric.tag_source)),
          measure: metric.measure,
          keep: metric.keep,
          counter?: metric.kind == :counter and metric.measure == nil
        )
      end)

    hconf(plan_name: name, tag_fns: tag_fns, entries: entries)
  end

  # The plan is read here rather than carried in the config, and that is a
  # memory decision, not a style one.
  #
  # `:telemetry.persist/0` compiles the whole handler table — every handler's
  # config included — into a module and loads it. A config that embeds the
  # plan therefore writes one copy of every metric in the reporter into that
  # module *per attached event*. An integration with a dozen events pays a
  # dozen copies, and each reporter start loads a new version of the module,
  # so the literal area grows by megabytes per start and is only reclaimed on
  # a purge. A test suite that starts twenty reporters in one VM exhausts
  # `literal_alloc` and takes the node down.
  #
  # `:persistent_term.get/1` is a lock-free read of a shared term — no copy
  # onto the caller's heap — and it happens once per event, not once per
  # metric, so a block of six metrics pays for it once.
  @doc false
  def handle(
        _event,
        measurements,
        metadata,
        hconf(plan_name: name, tag_fns: tag_fns, entries: entries)
      ) do
    dispatch(
      entries,
      measurements,
      metadata,
      Caliper.Plan.fetch!(name),
      compute_tags(tag_fns, metadata)
    )
  end

  # Unrolled for the common arities; a shared event rarely carries more than a
  # handful of distinct tag specs.
  defp compute_tags({a}, md), do: {a.(md)}
  defp compute_tags({a, b}, md), do: {a.(md), b.(md)}
  defp compute_tags({a, b, c}, md), do: {a.(md), b.(md), c.(md)}
  defp compute_tags({a, b, c, d}, md), do: {a.(md), b.(md), c.(md), d.(md)}

  defp compute_tags(fns, md) do
    fns |> Tuple.to_list() |> Enum.map(& &1.(md)) |> List.to_tuple()
  end

  defp dispatch([], _measurements, _metadata, _plan, _tags), do: :ok

  # Pure counter: no measurement lookup at all.
  defp dispatch(
         [entry(counter?: true, metric: metric, tag_idx: idx, keep: keep) | rest],
         measurements,
         metadata,
         plan,
         tags
       ) do
    if keep == nil or keep.(metadata) do
      Store.observe(plan, metric, elem(tags, idx), 1)
    end

    dispatch(rest, measurements, metadata, plan, tags)
  end

  defp dispatch(
         [entry(metric: metric, tag_idx: idx, measure: measure, keep: keep) | rest],
         measurements,
         metadata,
         plan,
         tags
       ) do
    if keep == nil or keep.(metadata) do
      case measure(measure, measurements, metadata) do
        value when is_number(value) -> Store.observe(plan, metric, elem(tags, idx), value)
        _ -> :ok
      end
    end

    dispatch(rest, measurements, metadata, plan, tags)
  end

  @compile {:inline, measure: 3}

  defp measure(nil, _measurements, _metadata), do: 1

  defp measure(key, measurements, _metadata) when is_atom(key) do
    case measurements do
      %{^key => value} -> value
      _ -> nil
    end
  end

  defp measure(fun, measurements, _metadata) when is_function(fun, 1), do: fun.(measurements)

  defp measure(fun, measurements, metadata) when is_function(fun, 2),
    do: fun.(measurements, metadata)
end
