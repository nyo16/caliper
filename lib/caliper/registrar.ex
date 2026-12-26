defmodule Caliper.Registrar do
  @moduledoc """
  Owns one reporter's storage: the ETS tables, the slabs, and series creation.

  This process is deliberately *off* the observe path. It is called exactly once
  per new series — never per observation — which is what makes it safe to
  serialize series creation through a single GenServer: the call buys atomic
  slot allocation, cardinality enforcement, and a race-free place to pre-render
  the export fragments, and it costs a few microseconds once in the life of a
  label set.

  Compare `telemetry_metrics_prometheus_core`, which routes *every scrape*
  through two `GenServer.call/2`s to its registry, and resolves distribution
  buckets there too.
  """

  use GenServer

  require Logger

  import Caliper.Plan, only: [plan: 1]

  alias Caliper.Metric
  alias Caliper.Naming
  alias Caliper.Plan
  alias Caliper.Store

  defstruct [
    :name,
    :index_tab,
    :catalog_tab,
    :metrics,
    global_tags: [],
    chunks: %{},
    counts: %{},
    next_id: 0
  ]

  # ---------------------------------------------------------------------------
  # API
  # ---------------------------------------------------------------------------

  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    GenServer.start_link(__MODULE__, opts, name: registrar(name))
  end

  @doc false
  # One atom per reporter, derived from a module name in the supervision tree.
  # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
  def registrar(name), do: Module.concat(name, Registrar)

  @doc """
  Resolves (creating if needed) the storage handle for one series.

  Returns `:overflow` when the metric is at its `:max_series` cap, so the caller
  can fold the sample into the overflow series rather than dropping it: the
  metric's total and sum stay correct even once the breakdown is lost. This is
  the OpenTelemetry cardinality-limit semantic, which prom_ex has no equivalent
  of at all.
  """
  @spec create_series(Plan.t(), Metric.t(), tuple()) ::
          {:ok, {term(), non_neg_integer()}} | :overflow | :error
  def create_series(plan(name: name, index_tab: tab), %Metric{id: id} = metric, tags) do
    # Re-check: another process may have created it between our miss and this call.
    case :ets.lookup_element(tab, {id, tags}, 2, nil) do
      nil -> GenServer.call(registrar(name), {:create, metric, tags}, 15_000)
      handle -> {:ok, handle}
    end
  catch
    :exit, _ -> :error
  end

  @doc "Number of live series, per metric id."
  def series_counts(name), do: GenServer.call(registrar(name), :counts)

  # ---------------------------------------------------------------------------
  # Callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    name = Keyword.fetch!(opts, :name)
    metrics = Keyword.fetch!(opts, :metrics)
    global_tags = Keyword.get(opts, :global_tags, [])
    resource = Keyword.get(opts, :resource, %{})

    index_tab = Store.new_index_table()
    catalog_tab = Store.new_catalog_table()
    dense = Store.build_dense(metrics)

    p =
      plan(
        name: name,
        metrics: List.to_tuple(metrics),
        index_tab: index_tab,
        catalog_tab: catalog_tab,
        dense: dense,
        registrar: registrar(name),
        started_at: System.system_time(:nanosecond),
        names: Plan.name_index(metrics),
        global_tags: global_tags,
        resource: resource
      )

    state = %__MODULE__{
      name: name,
      index_tab: index_tab,
      catalog_tab: catalog_tab,
      metrics: List.to_tuple(metrics),
      global_tags: global_tags
    }

    state = Enum.reduce(metrics, state, &materialize_dense(&1, &2, dense, global_tags))

    Plan.store(p)
    {:ok, state}
  end

  @impl true
  def handle_call({:create, metric, tags}, _from, state) do
    case :ets.lookup_element(state.index_tab, {metric.id, tags}, 2, nil) do
      nil -> do_create(metric, tags, state)
      handle -> {:reply, {:ok, handle}, state}
    end
  end

  def handle_call(:counts, _from, state), do: {:reply, state.counts, state}

  @impl true
  def terminate(_reason, state) do
    Plan.erase(state.name)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Internals
  # ---------------------------------------------------------------------------

  defp do_create(%Metric{id: id} = metric, tags, state) do
    used = Map.get(state.counts, id, 0)

    if used >= metric.max_series and tags != overflow_tuple(metric) do
      warn_overflow(metric, used)
      {:reply, :overflow, state}
    else
      {handle, chunks} = Store.alloc(metric.kind, metric, Map.get(state.chunks, id, []))
      series_id = state.next_id

      true = :ets.insert(state.index_tab, {{id, tags}, handle})

      true =
        :ets.insert(
          state.catalog_tab,
          catalog_row(series_id, metric, tags, handle, state.global_tags)
        )

      {:reply, {:ok, handle},
       %{
         state
         | chunks: Map.put(state.chunks, id, chunks),
           counts: Map.put(state.counts, id, used + 1),
           next_id: series_id + 1
       }}
    end
  end

  defp overflow_tuple(%Metric{tags: tags}) do
    other = Caliper.overflow_value()
    tags |> Enum.map(fn _ -> other end) |> List.to_tuple()
  end

  defp warn_overflow(metric, used) do
    Logger.warning(
      "Caliper: metric #{metric.prom_name} hit its cardinality cap " <>
        "(#{used} series, max_series: #{metric.max_series}). Further label " <>
        "combinations fold into the #{Caliper.overflow_value()} series. " <>
        "Reduce tag cardinality or raise :max_series."
    )
  end

  # Dense metrics materialize their whole series space at boot. Doing it here
  # keeps the observe path free of any creation branch at all.
  defp materialize_dense(%Metric{dense_size: nil}, state, _dense, _global), do: state

  defp materialize_dense(%Metric{id: id} = metric, state, dense, global) do
    case elem(dense, id) do
      nil ->
        state

      ref ->
        {next_id, rows} =
          metric
          |> Metric.dense_tag_tuples()
          |> Enum.reduce({state.next_id, []}, fn tags, {sid, acc} ->
            slot = Store.dense_slot(metric, tags, 0)
            {sid + 1, [catalog_row(sid, metric, tags, {ref, slot}, global) | acc]}
          end)

        true = :ets.insert(state.catalog_tab, rows)
        %{state | next_id: next_id, counts: Map.put(state.counts, id, length(rows))}
    end
  end

  @doc false
  # Row layout, read only by the export path:
  #   {series_id, metric_id, handle, tags_tuple, label_iodata, otlp_attrs}
  #
  # `label_iodata` is flattened to a binary on purpose: ETS copies terms to the
  # reader's heap, but a refc binary over 64 bytes is shared rather than copied,
  # so a scrape over 10k series moves pointers instead of bytes. peep and TMPC
  # both rebuild, re-sort and re-escape every label set on every scrape.
  def catalog_row(series_id, %Metric{id: id} = metric, tags, handle, global_tags) do
    labels = render_labels(metric, tags, global_tags)
    {series_id, id, handle, tags, labels, otlp_attrs(metric, tags, global_tags)}
  end

  defp render_labels(%Metric{tags: []}, _tags, []), do: ""

  defp render_labels(%Metric{tags: keys}, tags, global_tags) do
    pairs =
      keys
      |> Enum.with_index()
      |> Enum.map(fn {key, i} ->
        [Naming.label_key(key), "=\"", Naming.escape_label(elem(tags, i)), ?"]
      end)

    globals =
      Enum.map(global_tags, fn {k, v} ->
        [Naming.label_key(k), "=\"", Naming.escape_label(v), ?"]
      end)

    IO.iodata_to_binary([?{, Enum.intersperse(globals ++ pairs, ?,), ?}])
  end

  # Encoded once, here, and spliced verbatim into every OTLP export for the
  # life of the series. Attribute blocks dominate an OTLP metrics payload, and
  # a series' attributes never change.
  defp otlp_attrs(%Metric{tags: keys}, tags, global_tags) do
    user =
      keys
      |> Enum.with_index()
      |> Enum.map(fn {key, i} -> {Atom.to_string(key), Naming.to_str(elem(tags, i))} end)

    globals = Enum.map(global_tags, fn {k, v} -> {Atom.to_string(k), Naming.to_str(v)} end)
    Caliper.OTLP.Proto.attributes(globals ++ user)
  end
end
