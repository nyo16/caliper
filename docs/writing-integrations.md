# Writing an integration

An integration is one module that declares every metric a library exposes, where
each comes from, and what options it accepts.

```elixir
defmodule MyApp.Metrics.Cache do
  use Caliper.Integration,
    name: :cache,
    requires: Cachex,
    prefix: [:cache]

  option :cache_name, required: true, doc: "The Cachex cache to instrument"
  option :duration_unit, default: :microsecond

  event [:cachex, Keyword.fetch!(opts, :cache_name), :lookup] do
    tag :result, values: ~w(hit miss)
    tag :store, from: :cache

    counter :lookups, doc: "Cache lookups"

    histogram :latency,
      measure: :duration,
      unit: {:native, :microsecond},
      doc: "Lookup latency"
  end

  poll every: :timer.seconds(10) do
    gauge :entries, measure: {__MODULE__, :size, []}, doc: "Entries held"
  end

  @doc false
  def size, do: Cachex.size!(:my_cache)
end
```

Then:

```elixir
integration MyApp.Metrics.Cache, cache_name: :my_cache
```

---

## `use Caliper.Integration`

| Option | Meaning |
|---|---|
| `:name` | the metric group; used for `drop_groups:` and for dashboard rows |
| `:prefix` | default name prefix, composed after the reporter's own |
| `:requires` | modules that must exist; missing ones produce one clear error at boot |
| `:doc` | module-level description |

`requires:` is the declarative form of wrapping the whole module in
`if Code.ensure_loaded?(Dep) do ... else <stub module> end`, which is the usual
way to make a plugin tolerate a missing optional dependency. Declare the
dependency; do not wrap the module.

## `option`

```elixir
option :repos, required: true, doc: "Repos to instrument"
option :duration_unit, default: :millisecond
```

Validated once, at boot, reporting everything that is wrong at once — rather
than a `KeyError` from whichever metric constructor happened to run first.

Inside `event` and `poll` blocks the validated `opts` keyword list is in scope,
so event names, prefixes and tag specs may depend on it.

## `event`

```elixir
event [:my_app, :repo, :query] do
  tag :source, default: "none"
  tag :command, from: [:query, :command]
  drop fn meta -> meta.source == "schema_migrations" end

  counter :queries, doc: "Queries executed"
  histogram :query_duration, measure: :query_time, unit: {:native, :millisecond}, doc: "..."
end
```

The block is rewritten into data at compile time, so it may contain **only**
declarations: `tag`, `keep`, `drop`, `counter`, `sum`, `gauge`, `histogram`. No
`if`, no assignments, no pipelines at statement level. Compute whatever you need
in the expressions *inside* a declaration, or in a named function.

Tags declared in the block apply to every metric in it. This is not only
clearer: metrics sharing a tag spec also share one extractor at runtime, so six
metrics on one event build their tags once.

### `tag`

| Form | Compiles to |
|---|---|
| `tag :status` | `metadata[:status]`, `""` when missing |
| `tag :status, from: [:conn, :status]` | a direct nested map match |
| `tag :status, default: "unknown"` | the same, with a different miss value |
| `tag :method, values: ~w(GET POST)` | the same, plus a declared domain |
| `tag :route, fun: &__MODULE__.route/1` | an escape hatch |

**Prefer `from:`/`default:`.** They compile to a map match with no function
call. Use `fun:` only for a real transformation, and point it at a named public
function — never an inline closure, which allocates per event.

**Use `values:` wherever the domain is genuinely closed.** A metric whose tags
all declare domains is stored in a dense slab: the observe path never touches
ETS, and the cardinality is bounded by construction. Values outside the domain
fold into `"__other__"` rather than minting a series.

**Do not stringify.** Tag values stay as the raw terms the event carried and are
rendered exactly once, when the series is created. Converting an atom to a
binary in a tag function allocates a fresh binary on every event.

### `keep` / `drop`

Evaluated before the measurement is read, so a dropped event costs one function
call and nothing else.

## `poll`

```elixir
poll every: :timer.seconds(5) do
  gauge :pool_size, measure: {MyApp.Repo, :pool_size, []}, doc: "..."

  gauge :queue_depth,
    measure: {__MODULE__, :depths, []},
    tags: [:queue],
    doc: "Jobs waiting"
end
```

The MFA returns:

* a number, for an untagged metric;
* `[{tag_values, number}]`, where `tag_values` is a keyword list;
* `:skip` to record nothing this round.

Polled metrics write straight into storage. There is no `:telemetry` round trip,
which removes an event dispatch, a measurements map and a metadata map per
metric per poll compared with the usual `telemetry_poller` pattern.

A raising MFA is logged at most once a minute and keeps running, rather than
being detached.

## Metric options

| Option | Applies to | Notes |
|---|---|---|
| `:doc` | all | always write one; it becomes `# HELP` and the panel description |
| `:unit` | all | `:byte`, `:second`, `:percent`, `{:native, :millisecond}`, `{scale, unit}` … |
| `:measure` | non-counters | a measurement key, or a 1-/2-arity function |
| `:tags` | all | per-metric tags, appended to the block's |
| `:buckets` | histograms | explicit `le` boundaries, in export units |
| `:scale` / `:range` | histograms | exponential resolution and window, in export units |
| `:prom_buckets` | histograms | rungs in the `le` ladder the text format exports (default 20) |
| `:max_series` | all | cardinality cap; beyond it, series merge into `__other__` |
| `:sinks` | all | route this metric to a subset of sinks |
| `:monotonic` | sums | `false` exports as a gauge |

### Units

`unit: {:native, :millisecond}` means "measurements arrive in
`:erlang.monotonic_time` native units; report milliseconds". The ratio is
resolved at registration and applied to aggregates at export, so no conversion
closure and no boxed float appears on the observe path.

The unit also drives the exported name (`_milliseconds`), the OTLP UCUM unit
(`ms`), the default histogram window, and the Grafana panel unit.

### Histograms

The default is a base-2 exponential histogram: no boundaries to guess, bounded
relative error, and a lossless mapping to OTLP. Tune it with:

```elixir
histogram :duration,
  measure: :duration,
  unit: {:native, :millisecond},
  scale: 5,                 # ~2.2% relative error at 4, ~1.1% at 5
  range: {0.1, 60_000},     # in export units
  doc: "..."
```

The exported `le` ladder is fixed at registration and is independent of the
storage resolution: `scale:` controls how precisely the distribution is
*recorded*, `prom_buckets:` how many rungs the Prometheus **text** format shows.
Lower it when exporting many thousands of distribution series through a text
endpoint; it does not affect OTLP, which ships the dense array as-is.

Declare explicit boundaries only when you need an exact ratio at a specific
threshold — an SLO burn rate over `le="0.3"`:

```elixir
histogram :duration, measure: :duration, unit: {:native, :second},
  buckets: [0.1, 0.3, 1.0, 3.0], doc: "..."
```

## Testing an integration

Emit real events and assert on the rendered exposition:

```elixir
test "records a query" do
  start_supervised!(MyApp.Metrics)

  :telemetry.execute([:my_app, :repo, :query], %{query_time: 1_000_000}, %{source: "users"})

  assert Caliper.scrape(MyApp.Metrics)
         |> IO.iodata_to_binary() =~ ~s(my_app_ecto_queries_total{source="users"} 1)
end
```

This asserts the whole pipeline — extractor, storage, naming, export — rather
than an intermediate structure.
