defmodule Caliper.Metric do
  @moduledoc """
  The compiled description of one metric family.

  A `%Caliper.Metric{}` is built once, at registration, and then never changes.
  Everything that can be precomputed is precomputed here so that neither the
  observe path nor the export path has to derive it again:

    * `:prom_name` / `:prom_header` — the sanitized Prometheus name and the
      full `# HELP` + `# TYPE` iodata block.
    * `:otlp_name` / `:otlp_unit` — the OTLP metric name and UCUM unit.
    * `:scale` — the factor applied *at export*, never at observe time.
      Storing raw measurements keeps the hot path integer-only and allocation
      free; `Telemetry.Metrics`' `:unit` conversion, by contrast, wraps the
      measurement in a closure and boxes a float on every single event.
    * `:slot_fun` — for metrics whose tag domains are fully enumerated, a
      compiled arithmetic index into a dense slab. No hashing, no ETS.
  """

  alias Caliper.Histogram
  alias Caliper.Naming

  @type kind :: :counter | :sum | :gauge | :histogram

  @type t :: %__MODULE__{
          id: non_neg_integer() | nil,
          # Empty until `compile/2` runs: the struct is built field by field
          # and only then compiled, so the type has to admit the intermediate
          # state rather than describe the finished one.
          name: [atom()],
          ref_name: [atom()],
          kind: kind(),
          doc: String.t(),
          group: atom(),
          unit: term(),
          scale: number(),
          sum_scale: pos_integer(),
          tags: [atom()],
          tag_domains: %{optional(atom()) => [String.t()] | :dynamic},
          dense_size: pos_integer() | nil,
          dense_plan: [{%{optional(term()) => non_neg_integer()}, pos_integer()}],
          event: [atom()] | nil,
          measure: atom() | (map() -> number()) | (map(), map() -> number()) | nil,
          tag_source: (map() -> tuple()) | nil,
          keep: (map() -> boolean()) | nil,
          hist: Histogram.scheme() | nil,
          monotonic: boolean(),
          max_series: pos_integer(),
          prom_name: String.t(),
          prom_header: iodata(),
          prom_kind: String.t(),
          otlp_name: String.t(),
          otlp_unit: String.t(),
          sinks: :all | [atom()],
          poll: {module(), atom(), [term()]} | nil,
          poll_every: pos_integer() | nil
        }

  defstruct id: nil,
            name: [],
            ref_name: [],
            kind: :counter,
            doc: "",
            group: :default,
            unit: :unit,
            scale: 1,
            sum_scale: 1,
            tags: [],
            tag_domains: %{},
            dense_size: nil,
            dense_plan: [],
            event: nil,
            measure: nil,
            tag_source: nil,
            keep: nil,
            hist: nil,
            monotonic: true,
            max_series: 10_000,
            prom_name: "",
            prom_header: [],
            prom_kind: "counter",
            otlp_name: "",
            otlp_unit: "",
            sinks: :all,
            poll: nil,
            poll_every: nil

  @doc """
  Finalizes a partially-built metric: derives names, headers, units, the
  histogram scheme and the dense-slot plan.

  Called once per metric at registration. Everything here is deliberately
  expensive-but-once.
  """
  @spec compile(t(), keyword()) :: t()
  def compile(%__MODULE__{} = m, opts \\ []) do
    prefix = Keyword.get(opts, :prefix, [])
    name = prefix ++ m.name

    {scale, unit_word, ucum} = Naming.unit_info(m.unit)
    prom_kind = prom_kind(m)

    prom_name = Naming.prometheus_name(name, unit_word, prom_kind, m.monotonic)
    otlp_name = Naming.otlp_name(name)

    hist =
      case m.kind do
        :histogram -> Histogram.compile(Keyword.get(opts, :hist, []), scale, m.unit)
        _ -> nil
      end

    dense_size = dense_size(m.tags, m.tag_domains)
    dense_plan = if dense_size, do: dense_plan(m.tags, m.tag_domains), else: []

    %{
      m
      | name: name,
        ref_name: m.name,
        scale: scale,
        hist: hist,
        dense_size: dense_size,
        dense_plan: dense_plan,
        prom_name: prom_name,
        prom_kind: prom_kind,
        prom_header: [
          "# HELP ",
          prom_name,
          " ",
          Naming.escape_help(m.doc),
          ?\n,
          "# TYPE ",
          prom_name,
          " ",
          prom_kind,
          ?\n
        ],
        otlp_name: otlp_name,
        otlp_unit: ucum
    }
  end

  defp prom_kind(%{kind: :counter}), do: "counter"
  defp prom_kind(%{kind: :histogram}), do: "histogram"
  defp prom_kind(%{kind: :gauge}), do: "gauge"
  defp prom_kind(%{kind: :sum, monotonic: true}), do: "counter"
  defp prom_kind(%{kind: :sum, monotonic: false}), do: "gauge"

  @max_dense_size 4_096

  @doc "Largest series space a dense slab will materialize before falling back to sparse."
  def max_dense_size, do: @max_dense_size

  # A metric whose every tag has an enumerated domain gets a dense slab:
  # the series index is pure arithmetic, so the observe path never touches ETS.
  #
  # Past `@max_dense_size` the trade flips: materializing the whole cartesian
  # product costs boot time and catalog rows for series that will never be
  # touched, so a large product falls back to the sparse path, which allocates
  # series on first use.
  defp dense_size([], _), do: 1

  defp dense_size(tags, domains) do
    Enum.reduce_while(tags, 1, fn tag, acc ->
      case Map.get(domains, tag, :dynamic) do
        :dynamic -> {:halt, nil}
        values when is_list(values) -> {:cont, acc * (length(values) + 1)}
      end
    end)
    |> case do
      nil -> nil
      size when size > @max_dense_size -> nil
      size -> size
    end
  end

  # The observe path resolves a tag value to its position with one
  # `:erlang.map_get/2`. A linear scan of the declared list would make the
  # dense path O(|domain|) per tag per event, which is fine for a handful of
  # HTTP verbs and catastrophic for a few hundred route templates.
  defp dense_plan(tags, domains) do
    Enum.map(tags, fn tag ->
      values = Map.fetch!(domains, tag)
      index = values |> Enum.with_index() |> Map.new()
      {index, length(values) + 1}
    end)
  end

  @doc """
  The ordered list of tag-value tuples a dense metric can hold, in slot order.

  Slot `i` of the dense slab corresponds to element `i` of this list. The extra
  `"__other__"` value per tag is the overflow bucket for values outside the
  declared domain, so an unexpected label value degrades resolution instead of
  leaking cardinality.
  """
  @spec dense_tag_tuples(t()) :: [tuple()]
  def dense_tag_tuples(%__MODULE__{tags: [], dense_size: 1}), do: [{}]

  def dense_tag_tuples(%__MODULE__{tags: tags, tag_domains: domains}) do
    tags
    |> Enum.map(fn tag -> Map.fetch!(domains, tag) ++ [Caliper.overflow_value()] end)
    |> cartesian()
    |> Enum.map(&List.to_tuple/1)
  end

  # Order must match `Caliper.Store.dense_slot/2`: last tag varies fastest.
  defp cartesian([]), do: [[]]

  defp cartesian([head | rest]) do
    tail = cartesian(rest)
    for value <- head, suffix <- tail, do: [value | suffix]
  end
end
