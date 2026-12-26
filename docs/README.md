# Caliper documentation

Fast, declarative telemetry metrics for the BEAM. One storage, many sinks.

## Start here

| | |
|---|---|
| [getting-started.md](getting-started.md) | install, define a reporter, serve metrics, record your own |
| [metrics.md](metrics.md) | the four kinds, units, tags, cardinality control |
| [dsl.md](dsl.md) | every macro and every option |

## Using it

| | |
|---|---|
| [integrations/](integrations/README.md) | the 23 integrations that ship, one generated page each |
| [sinks.md](sinks.md) | Prometheus, OTLP, StatsD, and writing your own |
| [dashboards.md](dashboards.md) | Grafana dashboards generated from the declarations |
| [operations.md](operations.md) | the local stack, scraping, debugging cardinality, migrating from prom_ex |

## Extending it

| | |
|---|---|
| [writing-integrations.md](writing-integrations.md) | instrument a library with the DSL |
| [sinks.md#writing-a-sink](sinks.md#writing-a-sink) | export somewhere new |

## Understanding it

| | |
|---|---|
| [design.md](design.md) | why the storage, the histograms and the export path are shaped this way |
| [../bench/README.md](../bench/README.md) | measured comparison against peep and telemetry_metrics_prometheus_core |

## The short version

```elixir
defmodule MyApp.Metrics do
  use Caliper, otp_app: :my_app

  integration Caliper.Integrations.Beam
  integration Caliper.Integrations.Phoenix
  integration Caliper.Integrations.Ecto, repos: [MyApp.Repo]
  integration Caliper.Integrations.Logger

  sink Caliper.Sink.Prometheus, port: 9568
  sink Caliper.Sink.OTLP, endpoint: "http://otel-collector:4318"

  counter :signups, doc: "Completed signups", tags: [plan: ~w(free pro)]
end
```

```elixir
children = [MyApp.Metrics, MyApp.Repo, MyAppWeb.Endpoint]
```

Four things that are different from what you may be used to:

* **Declarations are compiled.** Metric names, units, tag keys and tag domains
  are known at compile time, so the observe path has no closures and no map
  building, and the dashboards and these docs are generated rather than written.
* **Conversion happens at export.** Measurements are stored raw as integers;
  `unit: {:native, :millisecond}` is applied to aggregates, not to samples.
* **Distributions are exponential histograms.** No bucket boundaries to guess,
  bounded relative error, and a lossless mapping to OTLP.
* **Cardinality is declared.** `values:` bounds a metric by construction;
  `max_series:` merges the overflow into `__other__` instead of dropping it.
