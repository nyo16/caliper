defmodule Caliper.Histogram do
  @moduledoc """
  Distribution storage: one fixed-size `:atomics` array per series.

  Two schemes, both resolved to a plain index computation at registration:

    * `:exponential` (default) — OpenTelemetry base-2 exponential buckets.
      `base = 2 ** (2 ** -scale)`, bucket `i` covers `(base**i, base**(i+1)]`,
      so the index is `ceil(log2(v) * 2**scale) - 1`: one BIF, one multiply,
      one `ceil`. Bounded *relative* error, no bucket boundaries to guess, and
      it maps losslessly onto OTLP `ExponentialHistogram` and Prometheus native
      histograms, and by prefix-sum onto classic `le` buckets.

    * `:explicit` — classic Prometheus `le` boundaries, dispatched by a
      compile-time-generated binary search. Kept because an SLO ratio over
      `le="0.3"` is exact, where any sketch is an estimate.

  ## Why a dense array and not sparse buckets

  Go's native histograms store buckets in a `sync.Map` and therefore need ~200
  lines of hot-path machinery (`limitBuckets`, `doubleBucketWidth`,
  `maybeWidenZeroBucket`) to stop the bucket count exploding. Bounding the
  *index range* instead makes all of that dead code: out-of-range values land in
  `underflow`/`overflow` slots, and the array is allocated once per series.

  ## Layout

  Index (1-based, single `:atomics` array per series):

      1  count
      2  sum, as an integer scaled by the metric's `:sum_scale`
      3  min  (scaled; sentinel `@unset_min` while empty)
      4  max  (scaled; sentinel `@unset_max` while empty)
      5  zero count   (v == 0)
      6  negative count
      7  underflow    (0 < v, below the index window)
      8  overflow     (above the index window)
      9..9+n-1  buckets

  `:atomics` guarantees that all operations on one array are mutually ordered,
  so a reader that reads `count` *after* the buckets can never report a count
  lower than the buckets it already summed. Export derives `count` from the
  slots it actually read, which makes a torn read impossible to observe as a
  non-monotonic histogram — the only tearing symptom Prometheus rejects.
  """

  @header_slots 8
  @unset_min 9_223_372_036_854_775_807
  @unset_max -9_223_372_036_854_775_808

  defmodule Exponential do
    @moduledoc "Base-2 exponential bucket scheme (OTel `ExponentialHistogram`)."
    @enforce_keys [:scale, :factor, :bias, :min_index, :max_index, :n_buckets, :prom_view]
    defstruct [:scale, :factor, :bias, :min_index, :max_index, :n_buckets, :prom_view]

    @type t :: %__MODULE__{
            scale: integer(),
            factor: float(),
            bias: float(),
            min_index: integer(),
            max_index: integer(),
            n_buckets: pos_integer(),
            prom_view: [{float(), non_neg_integer()}]
          }
  end

  defmodule Explicit do
    @moduledoc "Classic Prometheus `le` bucket scheme."
    @enforce_keys [:bounds, :n_buckets, :prom_view]
    defstruct [:bounds, :n_buckets, :prom_view]

    @type t :: %__MODULE__{
            bounds: tuple(),
            n_buckets: pos_integer(),
            prom_view: [{float(), non_neg_integer()}]
          }
  end

  @type scheme :: Exponential.t() | Explicit.t()

  @doc "Number of `:atomics` slots a series of this scheme needs."
  @spec slots(scheme()) :: pos_integer()
  def slots(%Exponential{n_buckets: n}), do: @header_slots + n
  def slots(%Explicit{n_buckets: n}), do: @header_slots + n

  @doc "Allocates the backing array for one series."
  @spec new(scheme()) :: :atomics.atomics_ref()
  def new(scheme) do
    ref = :atomics.new(slots(scheme), signed: true)
    :atomics.put(ref, 3, @unset_min)
    :atomics.put(ref, 4, @unset_max)
    ref
  end

  @doc """
  Compiles a user-supplied bucket declaration into a scheme.

  `export_scale` converts the metric's *stored* unit into its *exported* unit;
  declared ranges and `le` boundaries are given in exported units (seconds,
  bytes...) and converted here so the observe path never divides.
  """
  @spec compile(term(), number(), term()) :: scheme()
  def compile(nil, export_scale, unit), do: compile([], export_scale, unit)

  def compile(opts, export_scale, unit) when is_list(opts) do
    case Keyword.get(opts, :buckets) do
      bounds when is_list(bounds) and bounds != [] ->
        explicit(bounds, export_scale)

      _ ->
        exponential(opts, export_scale, unit)
    end
  end

  def compile(%Exponential{} = s, _, _), do: s
  def compile(%Explicit{} = s, _, _), do: s

  # A histogram with no declared range still needs a sensible window, and the
  # sensible window depends on what is being measured. Guessing from the unit
  # beats Prometheus' `DefBuckets` (fixed at .005..10 seconds regardless of the
  # metric) and beats peep's single global `max_value` default.
  # Windows are chosen to bracket what the thing being measured actually does —
  # 100 µs to a minute for a latency, a byte to a gigabyte for a payload —
  # rather than the full representable range. A wider window is not free: it
  # costs slots per series, and it stretches the `le` ladder the Prometheus text
  # format exports, which is what a heatmap's y-axis shows.
  @default_ranges %{
    "seconds" => {1.0e-4, 60.0},
    "milliseconds" => {0.1, 60_000.0},
    "microseconds" => {100.0, 6.0e7},
    "nanoseconds" => {1.0e5, 6.0e10},
    "bytes" => {1.0, 1.0e9},
    "kilobytes" => {1.0e-3, 1.0e6},
    "megabytes" => {1.0e-6, 1.0e3}
  }

  @doc false
  def default_range(unit) do
    {_scale, word, _ucum} = Caliper.Naming.unit_info(unit)
    Map.get(@default_ranges, word, {1.0e-3, 1.0e9})
  end

  defp explicit(bounds, export_scale) do
    stored =
      bounds
      |> Enum.map(&(&1 / export_scale))
      |> Enum.sort()
      |> Enum.dedup()

    view = stored |> Enum.with_index() |> Enum.map(fn {b, i} -> {b * export_scale, i} end)

    %Explicit{bounds: List.to_tuple(stored), n_buckets: length(stored) + 1, prom_view: view}
  end

  # The data model puts a usable exponential scale in [-10, 20], and
  # Prometheus' native histograms accept -4..8 and downscale above that. A
  # scale beyond 20 is unreadable by every consumer, and it breaks the
  # encoding before it gets there: the bucket index is `log2(v) * 2^scale`,
  # which at scale 28 exceeds `Int32` for an ordinary value and silently
  # truncates the `offset` on the wire, moving the whole distribution to a
  # different magnitude. Rejecting it at registration costs nothing, because
  # it is a compile-time declaration.
  @scale_range -10..20

  defp exponential(opts, export_scale, unit) do
    scale = Keyword.get(opts, :scale, 4)
    {lo, hi} = Keyword.get(opts, :range, default_range(unit))

    unless scale in @scale_range do
      raise ArgumentError,
            "histogram scale #{inspect(scale)} is outside #{inspect(@scale_range)}; " <>
              "OTLP consumers cannot represent it and the bucket index overflows Int32"
    end

    factor = :math.pow(2, scale)

    # Bucket indices are computed on the *stored* value but must describe the
    # *exported* one, since OTLP carries only `scale` and `offset`:
    #
    #   log2(v * export_scale) = log2(v) + log2(export_scale)
    #
    # so folding `log2(export_scale) * factor` into the index as a constant bias
    # makes the index exact in export units at no runtime cost. Without this the
    # exponential histogram would have to be re-based at export, or the sample
    # converted (and a float boxed) on every observation.
    bias = if export_scale == 1, do: 0.0, else: :math.log2(export_scale) * factor

    min_index = index_of(lo, factor)
    max_index = index_of(hi, factor)

    n_buckets = max_index - min_index + 1
    base = :math.pow(2, :math.pow(2, -scale))

    %Exponential{
      scale: scale,
      factor: factor,
      bias: bias,
      min_index: min_index,
      max_index: max_index,
      n_buckets: n_buckets,
      prom_view: prom_view(base, min_index, n_buckets, Keyword.get(opts, :prom_buckets, 20))
    }
  end

  # The Prometheus text format cannot express a native histogram, and emitting
  # one line per dense slot would mean hundreds of series per metric. Collapse
  # to a *fixed* ladder of `le` boundaries, chosen once at registration.
  #
  # Fixed matters: if the exported `le` set changed with which buckets happened
  # to be non-empty, every scrape would mint and retire series and
  # `histogram_quantile` would interpolate across a moving ladder.
  defp prom_view(base, min_index, n_buckets, target) do
    step = max(1, div(n_buckets + target - 1, target))

    (step - 1)
    |> Stream.iterate(&(&1 + step))
    |> Stream.take_while(&(&1 < n_buckets - 1))
    |> Enum.concat([n_buckets - 1])
    |> Enum.map(fn i -> {:math.pow(base, min_index + i + 1), i} end)
  end

  defp index_of(v, factor) when v > 0, do: ceil(:math.log2(v) * factor) - 1
  defp index_of(_, _), do: 0

  @doc """
  Records one observation. This is the hot path.

  Allocation budget: the boxed float produced by `log2`, and nothing else. No
  map, no tuple, no ETS write, no message.
  """
  @spec observe(:atomics.atomics_ref(), scheme(), number(), pos_integer()) :: :ok
  def observe(ref, scheme, value, sum_scale) do
    scaled = scale_value(value, sum_scale)

    :atomics.add(ref, 1, 1)
    :atomics.add(ref, 2, scaled)
    bump_bucket(ref, scheme, value)
    update_min(ref, scaled)
    update_max(ref, scaled)
    :ok
  end

  defp scale_value(v, 1) when is_integer(v), do: v
  defp scale_value(v, scale) when is_integer(v), do: v * scale
  defp scale_value(v, scale) when is_float(v), do: round(v * scale)

  defp bump_bucket(ref, _scheme, value) when value == 0, do: :atomics.add(ref, 5, 1)
  defp bump_bucket(ref, _scheme, value) when value < 0, do: :atomics.add(ref, 6, 1)

  defp bump_bucket(
         ref,
         %Exponential{factor: factor, bias: bias, min_index: lo, max_index: hi},
         value
       ) do
    idx = ceil(:math.log2(value) * factor + bias) - 1

    cond do
      idx < lo -> :atomics.add(ref, 7, 1)
      idx > hi -> :atomics.add(ref, 8, 1)
      true -> :atomics.add(ref, @header_slots + idx - lo + 1, 1)
    end
  end

  defp bump_bucket(ref, %Explicit{bounds: bounds}, value) do
    :atomics.add(ref, @header_slots + bsearch(bounds, value, 0, tuple_size(bounds)) + 1, 1)
  end

  # Returns the index of the first bound >= value, i.e. the `le` bucket.
  defp bsearch(_bounds, _value, lo, hi) when lo >= hi, do: lo

  defp bsearch(bounds, value, lo, hi) do
    mid = div(lo + hi, 2)

    if value <= elem(bounds, mid),
      do: bsearch(bounds, value, lo, mid),
      else: bsearch(bounds, value, mid + 1, hi)
  end

  # Bounded CAS loop. A new extreme is rare and the loop converges; giving up
  # after a few tries keeps a preempted writer from spinning a scheduler, which
  # is the BEAM-specific hazard that makes Go's `waitForCooldown` unportable.
  defp update_min(ref, value), do: cas_min(ref, value, 8)
  defp update_max(ref, value), do: cas_max(ref, value, 8)

  defp cas_min(_ref, _value, 0), do: :ok

  defp cas_min(ref, value, tries) do
    current = :atomics.get(ref, 3)

    if value >= current do
      :ok
    else
      case :atomics.compare_exchange(ref, 3, current, value) do
        :ok -> :ok
        _ -> cas_min(ref, value, tries - 1)
      end
    end
  end

  defp cas_max(_ref, _value, 0), do: :ok

  defp cas_max(ref, value, tries) do
    current = :atomics.get(ref, 4)

    if value <= current do
      :ok
    else
      case :atomics.compare_exchange(ref, 4, current, value) do
        :ok -> :ok
        _ -> cas_max(ref, value, tries - 1)
      end
    end
  end

  @doc """
  Reads one series into a plain map.

  `:count` is derived from the slots actually read rather than from slot 1, so
  `count == Σbuckets` holds by construction even if a concurrent writer landed
  between two reads. That is the one invariant Prometheus and OTLP both require.
  """
  @spec read(:atomics.atomics_ref(), scheme(), pos_integer()) :: map()
  def read(ref, scheme, sum_scale) do
    n = bucket_count(scheme)
    buckets = read_buckets(ref, n, @header_slots + n, [])

    zero = :atomics.get(ref, 5)
    neg = :atomics.get(ref, 6)
    under = :atomics.get(ref, 7)
    over = :atomics.get(ref, 8)
    sum = :atomics.get(ref, 2)
    raw_min = :atomics.get(ref, 3)
    raw_max = :atomics.get(ref, 4)

    count = zero + neg + under + over + Enum.sum(buckets)

    %{
      count: count,
      sum: sum / sum_scale,
      min: if(raw_min == @unset_min, do: nil, else: raw_min / sum_scale),
      max: if(raw_max == @unset_max, do: nil, else: raw_max / sum_scale),
      zero_count: zero,
      negative_count: neg,
      underflow: under,
      overflow: over,
      buckets: buckets,
      scheme: scheme
    }
  end

  defp read_buckets(_ref, 0, _slot, acc), do: acc

  defp read_buckets(ref, n, slot, acc),
    do: read_buckets(ref, n - 1, slot - 1, [:atomics.get(ref, slot) | acc])

  defp bucket_count(%Exponential{n_buckets: n}), do: n
  defp bucket_count(%Explicit{n_buckets: n}), do: n

  @doc """
  Cumulative `le` boundaries and counts for the Prometheus text format.

  Returns `[{upper_bound_in_export_units, cumulative_count}]` with `:infinity`
  last. For the exponential scheme this is where the dense array collapses into
  the classic representation: `underflow` folds into the first non-empty bucket
  and trailing zeros are dropped, so a 400-slot array typically yields a few
  dozen lines.
  """
  @spec le_buckets(map(), number()) :: [{number() | :infinity, non_neg_integer()}]
  def le_buckets(%{scheme: scheme, buckets: buckets} = r, _export_scale) do
    base = r.zero_count + r.negative_count + r.underflow
    counts = :array.from_list(buckets)

    {lines, running, _next} =
      Enum.reduce(view(scheme), {[], base, 0}, fn {bound, upto}, {acc, running, from} ->
        running = running + sum_range(counts, from, upto)
        {[{bound, running} | acc], running, upto + 1}
      end)

    Enum.reverse([{:infinity, running + r.overflow} | lines])
  end

  defp view(%Exponential{prom_view: v}), do: v
  defp view(%Explicit{prom_view: v}), do: v

  defp sum_range(_counts, from, upto) when from > upto, do: 0

  defp sum_range(counts, from, upto) do
    Enum.reduce(from..upto, 0, fn i, acc -> acc + :array.get(i, counts) end)
  end

  @doc """
  OTLP `ExponentialHistogramDataPoint` shape: `{scale, offset, dense_counts}`.

  Leading and trailing zero buckets are trimmed, which is the only sparsification
  OTLP wants ("OTel is Prometheus with a single span").

  `underflow` folds into the lowest bucket and `overflow` into the highest,
  the same way `le_buckets/2` folds them into the first line and `+Inf`. The
  data model requires `sum(bucket_counts) + zero_count == count`, and an
  observation outside the index window is still counted — so leaving the two
  out produced a point whose buckets did not add up to its own count, for
  every push sink. A value above the window is not representable at this
  scale; the highest bucket is where it is least wrong, and it keeps the
  count, the sum and `max` consistent with each other.
  """
  @spec otlp_buckets(map()) :: {integer(), integer(), [non_neg_integer()]} | :not_exponential
  def otlp_buckets(%{scheme: %Exponential{} = s, buckets: buckets} = r) do
    {offset, trimmed} = buckets |> fold_edges(r) |> trim(s.min_index)
    {s.scale, offset, trimmed}
  end

  def otlp_buckets(_), do: :not_exponential

  # Folded before trimming, so a histogram whose every observation overflowed
  # still yields one non-empty bucket rather than an empty array.
  defp fold_edges(buckets, %{underflow: 0, overflow: 0}), do: buckets

  defp fold_edges(buckets, %{underflow: under, overflow: over}) do
    last = length(buckets) - 1

    buckets
    |> List.update_at(0, &(&1 + under))
    |> List.update_at(last, &(&1 + over))
  end

  defp trim(buckets, min_index) do
    leading = Enum.take_while(buckets, &(&1 == 0)) |> length()

    trimmed =
      buckets
      |> Enum.drop(leading)
      |> Enum.reverse()
      |> Enum.drop_while(&(&1 == 0))
      |> Enum.reverse()

    {min_index + leading, trimmed}
  end
end
