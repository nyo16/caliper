# Getting started

## Install

```elixir
def deps do
  [
    {:caliper, "~> 0.1"},
    # Only if you want Caliper to run its own metrics listener:
    {:bandit, "~> 1.0"}
  ]
end
```

`:telemetry` 1.4+ is the only hard runtime dependency. `Plug`, `Bandit`,
`Ecto`, `Phoenix`, `Oban`, `Cachex`, `Nebulex` and the rest are optional: an
integration declares what it `requires:` and raises one clear error at boot if
it is missing.

## Define a reporter

A *reporter* is one module. It names the integrations you want, the sinks you
export through, and any metrics your own code records.

```elixir
defmodule MyApp.Metrics do
  use Caliper, otp_app: :my_app

  integration Caliper.Integrations.Beam
  integration Caliper.Integrations.Plug, router: MyAppWeb.Router
  integration Caliper.Integrations.Ecto, repos: [MyApp.Repo]

  sink Caliper.Sink.Prometheus, port: 9568

  counter :signups,
    doc: "Completed signups",
    tags: [plan: ~w(free pro enterprise)]
end
```

Add it to your supervision tree, high up — before anything that emits events
you care about:

```elixir
def start(_type, _args) do
  children = [
    MyApp.Metrics,
    MyApp.Repo,
    MyAppWeb.Endpoint
  ]

  Supervisor.start_link(children, strategy: :one_for_one, name: MyApp.Supervisor)
end
```

That is the whole setup. `http://localhost:9568/metrics` now serves the
Prometheus exposition.

## Metric names

`otp_app` becomes the name prefix, so the `:signups` counter above exports as
`my_app_signups_total` and the Ecto integration's metrics as
`my_app_ecto_query_duration_milliseconds`. Override with `prefix:`:

```elixir
use Caliper, otp_app: :my_app, prefix: [:acme]
```

Suffixes follow the OpenTelemetry/Prometheus compatibility rules: the unit word
first, then `_total` on monotonic counters. You never write them yourself —
declaring `unit: :second` on a counter named `:wait` produces
`my_app_wait_seconds_total`.

## Serving metrics

### Its own listener (recommended)

```elixir
sink Caliper.Sink.Prometheus, port: 9568
```

A separate Bandit listener on its own port. The reason to prefer this: a
metrics endpoint is most valuable exactly when the application endpoint is
saturated, and a separate acceptor pool keeps it reachable.

Lock it down with `auth:`:

```elixir
sink Caliper.Sink.Prometheus,
  port: 9568,
  auth: {:bearer, {:system, "METRICS_TOKEN"}}
```

### Mounted in your own router

```elixir
# endpoint.ex, before the router
plug Caliper.Sink.Prometheus.Plug, reporter: MyApp.Metrics, path: "/metrics"
```

Declare the sink with no `port:` (or omit it entirely) so it does not also
start a listener.

### Pushed over OTLP

```elixir
sink Caliper.Sink.OTLP,
  endpoint: "http://otel-collector:4318",
  temporality: :cumulative
```

See [sinks.md](sinks.md).

## Recording your own metrics

Three shapes, increasing in speed:

```elixir
# 1. By name.
Caliper.inc(MyApp.Metrics, :signups, plan: "pro")

# 2. Generated accessor — a typo is a compile error, not a runtime surprise.
MyApp.Metrics.signups(plan: "pro") |> Caliper.inc()

# 3. Hoisted handle — resolve once, keep it, then every record is one NIF call.
defmodule MyApp.Worker do
  use GenServer

  def init(queue) do
    {:ok, %{processed: MyApp.Metrics.jobs_processed(queue: queue)}}
  end

  def handle_info(:job, state) do
    Caliper.inc(state.processed)
    {:noreply, state}
  end
end
```

Most metrics use none of these: they come from an integration that subscribes
to `:telemetry` events your libraries already emit.

`Caliper.observe/4` records a histogram sample or adds to a sum,
`Caliper.set/4` sets a gauge.

## Checking what you have

```elixir
iex> MyApp.Metrics.scrape() |> IO.iodata_to_binary() |> IO.puts()

iex> Caliper.series_counts(MyApp.Metrics)
%{"my_app_http_requests_total" => 318, "my_app_signups_total" => 3}
```

`series_counts/1` is the first thing to look at when a metric's cardinality
surprises you. See [operations.md](operations.md).

## Local Prometheus and Grafana

```sh
docker compose -f docker/docker-compose.yml up -d
mix caliper.dashboard MyApp.Metrics --out docker/grafana/dashboards/app.json
```

Prometheus on 9090, Grafana on 3000 with the generated dashboard provisioned,
an OpenTelemetry Collector on 4318. See [operations.md](operations.md).

## Where next

| | |
|---|---|
| The four metric kinds, units, tags, cardinality | [metrics.md](metrics.md) |
| Every option of the DSL | [dsl.md](dsl.md) |
| Writing an integration for a library | [writing-integrations.md](writing-integrations.md) |
| What ships in the box | [integrations/](integrations/README.md) |
| Prometheus, OTLP, StatsD, and writing a sink | [sinks.md](sinks.md) |
| Generated Grafana dashboards | [dashboards.md](dashboards.md) |
| Why any of this is shaped the way it is | [design.md](design.md) |
