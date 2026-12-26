# Grafana dashboards

```sh
mix caliper.dashboard MyApp.Metrics --out priv/dashboards/app.json
```

prom_ex ships ten curated dashboards, roughly 440 KB of `.json.eex`, and they
are genuinely good: a person laid out those panels, and a generator would not
infer some of them. The cost of that approach is that the JSON is a second
source of truth — it has to be edited by hand whenever a metric is added,
renamed or re-united, and nothing fails when it is not.

Caliper takes the other side of that trade: less hand-tuning, but a dashboard
that cannot drift from the metrics it charts.

Caliper already knows every metric's name, kind, unit, tag keys, tag domains and
description. The dashboard is derived from that.

## What is generated

| From | To |
|---|---|
| `metric.group` | a Grafana row per integration, in declaration order |
| `counter` / monotonic `sum` | timeseries of `rate(name[$__rate_interval])`, legend from the tag keys |
| `gauge` | timeseries, or a `stat` panel when the metric has no tags |
| `histogram` | three panels: p50/p90/p99 via `histogram_quantile`, a heatmap over `_bucket`, and a rate-of-count throughput graph |
| `metric.unit` | the Grafana panel unit (`ms`, `bytes`, `percentunit`, `s`, …) |
| a tag with `values:` | a `custom` template variable containing exactly those values |
| a tag without | a `label_values(metric, tag)` query variable |
| `metric.doc` | the panel description |

Every query is matched against `$job`, `$instance` and the per-tag variables,
so the generated dashboard is usable across environments without editing.

The README shows that table applied to `examples/demo`: the rate, quantile
and heatmap panels for one histogram, tag variables along the top, and a BEAM
row underneath, none of it hand-placed. The heatmap there is the storage
layout drawn directly — 20 fixed base-2 rungs from sub-millisecond to a
minute, which are the `:atomics` slots rather than anything computed at
scrape time.

## Options

| Flag | Meaning |
|---|---|
| `--out PATH` | file to write; defaults to `priv/dashboards/<uid>.json` |
| `--stdout` | write to standard output instead |
| `--title` / `--uid` | dashboard title and uid |
| `--datasource UID` | pin a datasource instead of the portable `${DS_PROMETHEUS}` variable |
| `--only a,b` / `--except a,b` | restrict to some metric groups |
| `--compact` | minified JSON |

The task runs `app.start` first, so integrations that read application
configuration resolve exactly as they do at runtime.

## Provisioning

Drop the JSON where Grafana's file provider can see it:

```yaml
# grafana/provisioning/dashboards/dashboards.yml
apiVersion: 1
providers:
  - name: Caliper
    folder: Caliper
    type: file
    allowUiUpdates: true
    options:
      path: /var/lib/grafana/dashboards
```

The compose stack in `docker/` is already wired this way.

## Uploading

```elixir
Caliper.Grafana.upload(MyApp.Metrics,
  url: "https://grafana.example.com",
  auth: {:bearer, System.fetch_env!("GRAFANA_TOKEN")},
  folder_uid: "abc123"
)
```

`POST /api/dashboards/db` with `overwrite: true`, over `:httpc`, no extra
dependency.

## Building on it

`Caliper.Grafana.dashboard/2` returns a plain map, so a project with opinions
about layout can post-process it:

```elixir
MyApp.Metrics
|> Caliper.Grafana.dashboard(title: "Production")
|> put_in(["refresh"], "30s")
|> Map.update!("panels", &(&1 ++ my_custom_panels()))
|> Caliper.Grafana.to_json()
|> then(&File.write!("priv/dashboards/prod.json", &1))
```

## Keeping it honest

Generated dashboards are worth regenerating in CI rather than committing and
forgetting:

```sh
mix caliper.dashboard MyApp.Metrics --out priv/dashboards/app.json
git diff --exit-code priv/dashboards/app.json
```

The same applies to the integration reference: `mix caliper.docs --check`
exits non-zero when a page no longer matches the declarations.
