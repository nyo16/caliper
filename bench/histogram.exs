# Pure distribution-storage cost: no telemetry, no registry, no tag extraction.
#
#   mix run bench/histogram.exs
#
# `Caliper.Histogram.observe/4` writes into one `:atomics` array per series:
# count, sum, min, max and the bucket. `Peep.Storage.Atomics.insert/2` writes
# count-in-bucket and sum. The extra min/max CAS pair is the price Caliper pays
# for an OTLP-complete data point, so it is measured rather than hidden.

require Logger
Logger.configure(level: :warning)

alias Caliper.Histogram

# Both schemes are compiled exactly as `Caliper.Metric.compile/2` compiles them:
# bounds are declared in export units, converted once, never at observe time.
exponential = Histogram.compile([], 1, :millisecond)

explicit =
  Histogram.compile(
    [buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000]],
    1,
    :millisecond
  )

exp_ref = Histogram.new(exponential)
exp_ref_float = Histogram.new(exponential)
explicit_ref = Histogram.new(explicit)

peep_metric =
  Telemetry.Metrics.distribution("bench.histogram.duration",
    event_name: [:bench, :histogram],
    measurement: :duration,
    tags: []
  )

peep_atomics = Peep.Storage.Atomics.new(peep_metric)

peep_custom_metric =
  Telemetry.Metrics.distribution("bench.histogram.duration",
    event_name: [:bench, :histogram],
    measurement: :duration,
    tags: [],
    reporter_options: [max_value: 10_000]
  )

peep_custom_atomics = Peep.Storage.Atomics.new(peep_custom_metric)

# A lognormal-ish spread of millisecond latencies, so bucket indices vary the
# way they do in production rather than hitting one hot cache line.
values =
  Enum.map(1..1024, fn i ->
    x = :math.exp(:rand.normal(2.5, 1.1))
    max(1, round(x) + rem(i, 3))
  end)

int_values = List.to_tuple(values)
float_values = values |> Enum.map(&(&1 * 1.0)) |> List.to_tuple()

slots = fn
  %Histogram.Exponential{n_buckets: n} -> n
  %Histogram.Explicit{n_buckets: n} -> n
end

IO.puts("""

bucket array sizes
  caliper exponential (scale 4, default millisecond range): #{slots.(exponential)} buckets + 8 header slots
  caliper explicit (12 boundaries):                         #{slots.(explicit)} buckets + 8 header slots
  peep exponential (default max_value 1_000_000_000):       #{Peep.Buckets.Exponential.number_of_buckets(Peep.Buckets.Exponential.config(peep_metric))} buckets
  peep exponential (max_value 10_000):                      #{Peep.Buckets.Exponential.number_of_buckets(Peep.Buckets.Exponential.config(peep_custom_metric))} buckets
""")

Benchee.run(
  %{
    "baseline (pick value only)" => fn ->
      elem(int_values, :rand.uniform(1024) - 1)
    end,
    "caliper exponential (integer)" => fn ->
      Histogram.observe(exp_ref, exponential, elem(int_values, :rand.uniform(1024) - 1), 1)
    end,
    "caliper exponential (float)" => fn ->
      Histogram.observe(
        exp_ref_float,
        exponential,
        elem(float_values, :rand.uniform(1024) - 1),
        1
      )
    end,
    "caliper explicit (integer)" => fn ->
      Histogram.observe(explicit_ref, explicit, elem(int_values, :rand.uniform(1024) - 1), 1)
    end,
    "peep atomics (default buckets)" => fn ->
      Peep.Storage.Atomics.insert(peep_atomics, elem(int_values, :rand.uniform(1024) - 1))
    end,
    "peep atomics (max_value 10_000)" => fn ->
      Peep.Storage.Atomics.insert(peep_custom_atomics, elem(int_values, :rand.uniform(1024) - 1))
    end
  },
  warmup: 1,
  time: 3,
  memory_time: 2,
  print: [fast_warning: false],
  formatters: [{Benchee.Formatters.Console, extended_statistics: false}]
)
