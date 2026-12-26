defmodule Caliper.Store do
  @moduledoc """
  Series resolution and the observe path.

  ## Two paths, picked at registration

  **Dense.** When every tag of a metric declares its value domain
  (`tags: [method: ~w(GET POST)]`), the whole series space is materialized at
  boot as one `:counters`/`:atomics` slab. The series index is then pure
  arithmetic — a mixed-radix fold over the tag tuple — so an observation is
  *one* NIF call with no hashing, no ETS and no allocation. No other BEAM
  metrics library does this; it is the single biggest win available, and it
  doubles as a hard cardinality bound.

  **Sparse.** Otherwise the series is resolved through one ETS
  `lookup_element/4` on a read-mostly table keyed by `{metric_id, tag_tuple}`.
  The row holds only `{ref, idx}` so the copy that `lookup_element` performs
  stays tiny. Creation goes through `Caliper.Registrar`, which allocates the
  slot, enforces `:max_series`, and pre-renders the export fragments.

  ## Why `:counters` and not `:ets.update_counter`

  `:counters.new(n, [:write_concurrency])` keeps one cell per scheduler per
  index, so concurrent writers never touch the same cache line and never take a
  lock; `get/2` sums the cells. `:ets.update_counter` on a shared `set` still
  contends on a bucket lock — the measured difference on a single hot series is
  roughly 0.2M ops/s versus tens of millions. Reading costs
  `O(schedulers)` per series, which is paid once per scrape rather than once per
  event.

  Gauges use `:atomics` instead, because a gauge is a *set*, not an *add*.
  """

  alias Caliper.Histogram
  alias Caliper.Metric

  import Caliper.Plan, only: [plan: 1]

  @compile {:inline, dense_slot: 3}

  @chunk 512

  # `:atomics` arrays start at zero, but zero is a legitimate gauge value. A
  # sentinel distinguishes "never set" from "set to 0", so a declared-but-unused
  # gauge is absent from the scrape instead of reporting a fictitious 0.
  @gauge_unset -9_223_372_036_854_775_808

  @doc false
  def gauge_unset, do: @gauge_unset

  # ---------------------------------------------------------------------------
  # Table + slab lifecycle
  # ---------------------------------------------------------------------------

  @doc false
  def new_index_table do
    :ets.new(:caliper_index, [
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: :auto
    ])
  end

  @doc false
  def new_catalog_table do
    :ets.new(:caliper_catalog, [:public, :ordered_set, read_concurrency: true])
  end

  @doc """
  Allocates the dense slab for every metric whose tag domains are enumerated.

  Returns a tuple indexed by `metric_id`; `nil` means "sparse".
  """
  @spec build_dense([Metric.t()]) :: tuple()
  def build_dense(metrics) do
    metrics
    |> Enum.map(fn
      %Metric{dense_size: nil} ->
        nil

      %Metric{kind: :histogram} ->
        # Histograms always own one array per series: a dense slab of
        # 400-slot arrays would allocate the whole cartesian product up front.
        nil

      %Metric{dense_size: size, kind: kind} ->
        new_scalar_slab(kind, size)
    end)
    |> List.to_tuple()
  end

  defp new_scalar_slab(:gauge, size) do
    ref = :atomics.new(size, signed: true)
    for i <- 1..size, do: :atomics.put(ref, i, @gauge_unset)
    ref
  end

  defp new_scalar_slab(_, size), do: :counters.new(size, [:write_concurrency])

  # ---------------------------------------------------------------------------
  # Observe
  # ---------------------------------------------------------------------------

  @doc """
  Records `value` for `metric` at `tags`.

  `tags` is a tuple positionally matching `metric.tags`. A tuple, not a map:
  building a 3-tuple costs 4 words and hashes in constant time, while the map
  that `Telemetry.Metrics` reporters put inside their ETS keys costs more to
  build, more to hash, and more to copy — on every single event.
  """
  @spec observe(Caliper.Plan.t(), Metric.t(), tuple(), number()) :: :ok
  def observe(plan, metric, tags, value)

  def observe(plan(dense: dense) = p, %Metric{id: id} = metric, tags, value) do
    case elem(dense, id) do
      nil ->
        sparse_observe(p, metric, tags, value)

      slab ->
        apply_scalar(metric.kind, slab, dense_slot(metric, tags, 0), value, metric.sum_scale)
    end
  end

  defp sparse_observe(plan(index_tab: tab) = p, %Metric{id: id} = metric, tags, value) do
    case :ets.lookup_element(tab, {id, tags}, 2, nil) do
      nil ->
        case Caliper.Registrar.create_series(p, metric, tags) do
          {:ok, handle} -> write(metric, handle, value)
          :overflow -> write_overflow(p, metric, value)
          :error -> :ok
        end

      handle ->
        write(metric, handle, value)
    end
  end

  defp write_overflow(p, metric, value) do
    case Caliper.Registrar.create_series(p, metric, overflow_tags(metric)) do
      {:ok, handle} -> write(metric, handle, value)
      _ -> :ok
    end
  end

  defp overflow_tags(%Metric{tags: tags}) do
    other = Caliper.overflow_value()
    tags |> Enum.map(fn _ -> other end) |> List.to_tuple()
  end

  defp write(%Metric{kind: :histogram, hist: scheme, sum_scale: s}, {ref, _}, value),
    do: Histogram.observe(ref, scheme, value, s)

  defp write(%Metric{kind: kind, sum_scale: s}, {ref, idx}, value),
    do: apply_scalar(kind, ref, idx, value, s)

  defp apply_scalar(:counter, ref, idx, _value, _s), do: :counters.add(ref, idx, 1)

  defp apply_scalar(:sum, ref, idx, value, 1) when is_integer(value),
    do: :counters.add(ref, idx, value)

  defp apply_scalar(:sum, ref, idx, value, s), do: :counters.add(ref, idx, scale(value, s))

  defp apply_scalar(:gauge, ref, idx, value, 1) when is_integer(value),
    do: :atomics.put(ref, idx, value)

  defp apply_scalar(:gauge, ref, idx, value, s), do: :atomics.put(ref, idx, scale(value, s))

  defp scale(v, s) when is_integer(v), do: v * s
  defp scale(v, s) when is_float(v), do: round(v * s)

  # ---------------------------------------------------------------------------
  # Dense slot arithmetic
  # ---------------------------------------------------------------------------

  @doc """
  Mixed-radix index of `tags` inside a dense slab. 1-based, matching
  `:counters`/`:atomics` indexing and `Caliper.Metric.dense_tag_tuples/1` order.
  """
  @spec dense_slot(Metric.t(), tuple(), non_neg_integer()) :: pos_integer()
  def dense_slot(%Metric{tags: []}, _tags, _), do: 1

  def dense_slot(%Metric{dense_plan: plan}, tags, _), do: dense_fold(plan, tags, 0, 0) + 1

  defp dense_fold([], _tags, _pos, acc), do: acc

  defp dense_fold([{index, radix} | rest], tags, pos, acc) do
    dense_fold(rest, tags, pos + 1, acc * radix + domain_index(index, elem(tags, pos), radix))
  end

  # One map lookup. An unknown value folds into the trailing overflow slot
  # (`radix - 1`) instead of minting a new series: Go's `ConstrainableLabels`,
  # made declarative.
  @compile {:inline, domain_index: 3}
  defp domain_index(index, value, radix) do
    case index do
      %{^value => i} -> i
      _ -> radix - 1
    end
  end

  # ---------------------------------------------------------------------------
  # Slab allocation (cold path, serialized through the registrar)
  # ---------------------------------------------------------------------------

  @doc false
  def alloc(:histogram, metric, chunks), do: {{Histogram.new(metric.hist), 0}, chunks}

  def alloc(kind, _metric, chunks) do
    case chunks do
      [{ref, used} | rest] when used < @chunk ->
        {{ref, used + 1}, [{ref, used + 1} | rest]}

      _ ->
        ref = new_scalar_slab(kind, @chunk)
        {{ref, 1}, [{ref, 1} | chunks]}
    end
  end
end
