defmodule Caliper.Handle do
  @moduledoc """
  A pre-resolved pointer to one series.

  Every mature metrics client ends up telling you to cache the per-label-set
  child — `client_golang`'s docs say so on `Counter` itself, `metrics-rs` says
  so on `counter!`. Neither makes it ergonomic. Here the handle is what the
  generated accessor returns, so caching it is the obvious thing to do:

      defmodule Worker do
        use GenServer

        def init(queue) do
          {:ok, %{processed: MyApp.Metrics.jobs_processed(queue: queue)}}
        end

        def handle_info(:job, state) do
          Caliper.inc(state.processed)
          {:noreply, state}
        end
      end

  Recording through a handle is one `:counters.add/3` (counters and sums), one
  `:atomics.put/3` (gauges) or the histogram's fixed sequence of `:atomics`
  operations. No metric lookup, no tag tuple, no ETS.
  """

  alias Caliper.Histogram
  alias Caliper.Metric
  alias Caliper.Store

  @enforce_keys [:kind, :ref, :idx, :sum_scale]
  defstruct [:kind, :ref, :idx, :sum_scale, :scheme, :name]

  @type t :: %__MODULE__{
          kind: Metric.kind(),
          ref: term(),
          idx: non_neg_integer(),
          sum_scale: pos_integer(),
          scheme: Histogram.scheme() | nil,
          name: [atom()]
        }

  @doc false
  def new(plan, %Metric{} = metric, tags) do
    {ref, idx} = resolve(plan, metric, tags)

    %__MODULE__{
      kind: metric.kind,
      ref: ref,
      idx: idx,
      sum_scale: metric.sum_scale,
      scheme: metric.hist,
      name: metric.name
    }
  end

  defp resolve(plan, %Metric{id: id} = metric, tags) do
    import Caliper.Plan, only: [plan: 1]
    plan(dense: dense, index_tab: tab) = plan

    case elem(dense, id) do
      nil ->
        case :ets.lookup_element(tab, {id, tags}, 2, nil) do
          nil ->
            case Caliper.Registrar.create_series(plan, metric, tags) do
              {:ok, handle} -> handle
              _ -> raise ArgumentError, "could not allocate series for #{metric.prom_name}"
            end

          handle ->
            handle
        end

      slab ->
        {slab, Store.dense_slot(metric, tags, 0)}
    end
  end

  @doc "Records `value` through a resolved handle."
  @spec record(t(), number()) :: :ok
  def record(%__MODULE__{kind: :counter, ref: ref, idx: idx}, n) when is_integer(n),
    do: :counters.add(ref, idx, n)

  def record(%__MODULE__{kind: :sum, ref: ref, idx: idx, sum_scale: 1}, n) when is_integer(n),
    do: :counters.add(ref, idx, n)

  def record(%__MODULE__{kind: :sum, ref: ref, idx: idx, sum_scale: s}, n),
    do: :counters.add(ref, idx, scale(n, s))

  def record(%__MODULE__{kind: :gauge, ref: ref, idx: idx, sum_scale: 1}, n) when is_integer(n),
    do: :atomics.put(ref, idx, n)

  def record(%__MODULE__{kind: :gauge, ref: ref, idx: idx, sum_scale: s}, n),
    do: :atomics.put(ref, idx, scale(n, s))

  def record(%__MODULE__{kind: :histogram, ref: ref, scheme: scheme, sum_scale: s}, n),
    do: Histogram.observe(ref, scheme, n, s)

  def record(%__MODULE__{kind: :counter, ref: ref, idx: idx}, n),
    do: :counters.add(ref, idx, trunc(n))

  defp scale(v, s) when is_integer(v), do: v * s
  defp scale(v, s) when is_float(v), do: round(v * s)
end
