defmodule Caliper.Plan do
  @moduledoc """
  The immutable, boot-time-resolved description of one reporter.

  Stored as a *single* `:persistent_term` entry. `:persistent_term.get/1` is a
  pointer dereference with no copy, which makes it the right place for
  everything the hot path needs to read and nothing it needs to write: a
  `:persistent_term.put/2` triggers a global scan of every process heap, so a
  design that writes one term per discovered series would pay a system-wide GC
  per new label set. Series live in ETS and `:counters`/`:atomics`; only this
  record lives in `:persistent_term`.
  """

  require Record

  Record.defrecord(:plan, [
    :name,
    :metrics,
    :index_tab,
    :catalog_tab,
    :dense,
    :registrar,
    :started_at,
    names: %{},
    global_tags: [],
    resource: %{}
  ])

  @type t ::
          record(:plan,
            name: atom(),
            metrics: tuple(),
            index_tab: :ets.tid(),
            catalog_tab: :ets.tid(),
            dense: tuple(),
            registrar: atom(),
            started_at: integer(),
            names: %{optional([atom()]) => Caliper.Metric.t()},
            global_tags: [{atom(), String.t()}],
            resource: map()
          )

  @compile {:inline, key: 1, fetch: 1, metric: 2}

  @spec key(atom()) :: {module(), atom()}
  def key(name), do: {__MODULE__, name}

  @spec fetch(atom()) :: t() | nil
  def fetch(name), do: :persistent_term.get(key(name), nil)

  @spec fetch!(atom()) :: t()
  def fetch!(name) do
    case fetch(name) do
      nil -> raise ArgumentError, "Caliper reporter #{inspect(name)} is not running"
      plan -> plan
    end
  end

  @spec store(t()) :: :ok
  def store(plan(name: name) = p), do: :persistent_term.put(key(name), p)

  @spec erase(atom()) :: :ok
  def erase(name) do
    :persistent_term.erase(key(name))
    :ok
  end

  @spec metric(t(), non_neg_integer()) :: Caliper.Metric.t()
  def metric(plan(metrics: metrics), id), do: elem(metrics, id)

  @spec metrics(t()) :: [Caliper.Metric.t()]
  def metrics(plan(metrics: metrics)), do: Tuple.to_list(metrics)

  @doc """
  Builds the name index: full (prefixed) names always resolve; declared names
  resolve too when unambiguous, so `Caliper.inc(MyApp.Metrics, :signups)` works
  without repeating the application prefix at every call site.
  """
  @spec name_index([Caliper.Metric.t()]) :: %{optional([atom()]) => Caliper.Metric.t()}
  def name_index(metrics) do
    full = Map.new(metrics, &{&1.name, &1})

    short =
      metrics
      |> Enum.group_by(& &1.ref_name)
      |> Enum.flat_map(fn
        {ref_name, [metric]} -> [{ref_name, metric}]
        {_ref_name, _ambiguous} -> []
      end)
      |> Map.new()

    Map.merge(short, full)
  end

  @spec by_name(t(), [atom()] | atom()) :: Caliper.Metric.t()
  def by_name(plan(names: names) = p, name) do
    key = List.wrap(name)

    case names do
      %{^key => metric} ->
        metric

      _ ->
        raise ArgumentError,
              "unknown metric #{inspect(key)} in reporter #{inspect(plan(p, :name))}. " <>
                "Known metrics: #{inspect(Map.keys(names))}"
    end
  end
end
