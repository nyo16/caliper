# DSL reference

Two macro surfaces: `use Caliper` for a reporter, `use Caliper.Integration`
for a reusable set of metrics.

---

## `use Caliper` — the reporter

```elixir
defmodule MyApp.Metrics do
  use Caliper, otp_app: :my_app

  integration Caliper.Integrations.Beam, poll_rate: 10_000
  integration Caliper.Integrations.Ecto, repos: [MyApp.Repo]

  sink Caliper.Sink.Prometheus, port: 9568
  sink Caliper.Sink.OTLP, endpoint: "http://localhost:4318"

  counter   :signups, doc: "Signups", tags: [plan: ~w(free pro)]
  gauge     :feature_flags, doc: "Flags enabled"
  histogram :report_size, doc: "Generated report size", unit: :byte
end
```

| Option | Meaning |
|---|---|
| `:otp_app` | application name; also the default metric prefix and the OTLP `service.name` |
| `:prefix` | override the name prefix (a list of atoms) |

### `integration module, opts`

Adds an integration. Options are passed through to it; `:otp_app` and `:prefix`
are supplied automatically if the integration does not override them.

### `sink module, opts`

Adds a sink. Sinks read shared storage, so order is irrelevant and adding one
costs nothing on the observe path. See [sinks.md](sinks.md).

### Metric declarations

`counter`, `sum`, `gauge` and `histogram` are available directly in a reporter
for metrics your own code records. A literal name also generates an accessor:

```elixir
MyApp.Metrics.signups(plan: "pro")   # => %Caliper.Handle{}
```

### Generated functions

| Function | Returns |
|---|---|
| `start_link/1`, `child_spec/1` | supervisor entry points |
| `scrape/0` | the Prometheus exposition as iodata |
| `<metric_name>/1` | a `Caliper.Handle` for the given tags |
| `__caliper_metrics__/1` | the metric list; used at boot and by `mix caliper.dashboard` |

### Start-time options

Passed to `start_link/1` or the child spec:

```elixir
{MyApp.Metrics,
 global_tags: [region: "eu-west-1", node: to_string(node())],
 resource: %{"deployment.environment" => "production"},
 drop_groups: [:live_view]}
```

| Option | Meaning |
|---|---|
| `:global_tags` | labels added to every series of every metric |
| `:resource` | OTLP resource attributes; also exported as Prometheus `target_info` |
| `:drop_groups` | integration names to exclude without removing the declaration |
| `:sinks` | override the declared sinks entirely (useful in tests and in the dev env) |

---

## `use Caliper.Integration`

```elixir
defmodule MyApp.Metrics.Cache do
  use Caliper.Integration,
    name: :cache,
    requires: Cachex,
    prefix: [:cache],
    doc: "Cachex hit ratio, size and memory."
end
```

| Option | Meaning |
|---|---|
| `:name` | the metric group; used for `drop_groups:`, dashboard rows and docs |
| `:prefix` | default name prefix, composed after the reporter's |
| `:requires` | modules that must exist; one clear error at boot if not |
| `:doc` | module description |

`requires:` is the declarative form of the
`if Code.ensure_loaded?(Dep) do ... else <stub> end` wrapper that optional-dep
plugins usually need. Declare the dependency; do not wrap the module.

### `option name, opts`

```elixir
option :repos, required: true, doc: "Repo modules to instrument"
option :duration_unit, default: :millisecond, doc: "Exported duration unit"
```

Validated once at boot, reporting everything missing at once rather than a
`KeyError` from whichever metric constructor happened to run first.

The validated keyword list is bound to `opts` inside `event` and `poll` blocks,
so declarations can depend on configuration.

### `event name do ... end`

```elixir
event [:my_app, :repo, :query] do
  tag :source, default: "none"
  tag :command, from: [:query, :command]
  drop &__MODULE__.migration?/1

  counter :queries, doc: "Queries executed"
  histogram :duration, measure: :total_time, unit: {:native, :millisecond}, doc: "..."
end
```

The block is rewritten into data at compile time, so it may contain **only**
declarations — `tag`, `keep`, `drop`, `counter`, `sum`, `gauge`, `histogram`.
No `if`, no assignments, no statement-level pipes. Compute inside a
declaration's arguments or in a named function:

```elixir
event telemetry_prefix(opts) ++ [:query] do
  ...
end
```

### `poll opts do ... end`

```elixir
poll every: :timer.seconds(10) do
  gauge :entries, measure: {__MODULE__, :size, []}, doc: "Entries held"

  gauge :queue_depth,
    measure: {__MODULE__, :depths, []},
    tags: [:queue],
    doc: "Jobs waiting"
end
```

| Option | Meaning |
|---|---|
| `:every` | interval in milliseconds, default 5 000 |

The `measure:` MFA returns:

* a number, for a metric with no tags;
* `[{tag_values, number}]`, where `tag_values` is a keyword list or a tuple
  positionally matching the metric's tags;
* `:skip` to record nothing this round.

Polled metrics write straight into storage — no `:telemetry` round trip, so no
measurements map and no metadata map per metric per poll. A raising MFA is
logged at most once a minute and keeps running rather than being detached.

---

## `tag`

| Form | Compiles to |
|---|---|
| `tag :status` | `metadata[:status]`, `""` when missing |
| `tag :status, default: "unknown"` | the same with a different miss value |
| `tag :status, from: [:conn, :status]` | a direct nested map match |
| `tag :status, from: :http_status` | a direct map match under another key |
| `tag :method, values: ~w(GET POST)` | the above, plus a declared domain |
| `tag :route, fun: &__MODULE__.route/1` | an arbitrary 1-arity function of the metadata |

Prefer `from:`/`default:` — they compile to a map match with no function call.
Use `fun:` only for a real transformation, and point it at a **named public
function**; an inline closure allocates per event.

Tag values stay as the raw terms the event carried. Do not stringify in a tag
function: values are rendered to text exactly once, at series creation.

`values:` declares the domain. When every tag of a metric has one, the metric
is stored in a dense slab — see [metrics.md](metrics.md#values-is-the-load-bearing-option).

## `keep` / `drop`

```elixir
keep &__MODULE__.interesting?/1
drop fn meta -> meta.source == "schema_migrations" end
```

Evaluated before the measurement is read, so a dropped event costs one function
call and nothing else. One per block; the last one wins.

## Metric options

| Option | Applies to | Notes |
|---|---|---|
| `:doc` | all | always write one; becomes `# HELP`, the OTLP description and the panel description |
| `:unit` | all | see [metrics.md](metrics.md#units) |
| `:measure` | `sum`, `gauge`, `histogram` | a measurement key, a 1-/2-arity function, or an MFA inside `poll` |
| `:tags` | all | per-metric tags, appended to the block's |
| `:monotonic` | `sum` | `false` exports as a gauge |
| `:buckets` | `histogram` | explicit `le` boundaries, in export units |
| `:scale` | `histogram` | exponential resolution; 4 (default) ≈ 2.2% error, 5 ≈ 1.1% |
| `:range` | `histogram` | `{min, max}` window, in export units |
| `:prom_buckets` | `histogram` | rungs in the `le` ladder the text format exports (default 20) |
| `:sum_scale` | `sum`, `gauge`, `histogram` | fixed-point divisor; derived from the unit by default |
| `:max_series` | all | cardinality cap; beyond it, series merge into `__other__` |
| `:sinks` | all | route this metric to a subset of sinks |
| `:event` | reporter-level declarations | subscribe a manual metric to an event |
| `:prefix` | all | override the block/integration prefix |
| `:group` | all | override the metric group |

---

## Public API

```elixir
Caliper.inc(reporter, name, tags \\ [])
Caliper.inc(handle, n \\ 1)

Caliper.observe(reporter, name, value, tags \\ [])
Caliper.observe(handle, value)

Caliper.set(reporter, name, value, tags \\ [])
Caliper.set(handle, value)

Caliper.handle(reporter, name, tags \\ [])   # hoistable
Caliper.scrape(reporter)                     # iodata
Caliper.snapshot(reporter, opts \\ [])       # %Caliper.Snapshot{}
Caliper.series_counts(reporter)              # %{prom_name => count}
```

`name` may be the declared name (`:signups`) or the fully prefixed one
(`[:my_app, :signups]`). The short form resolves whenever it is unambiguous.
