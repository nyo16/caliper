# Caliper demo

A standalone application that exercises the whole pipeline — the integration
DSL, dense and sparse storage, hoisted handles, polling, the Prometheus pull
sink and the OTLP push sink — against the docker stack in `docker/`.

## Run it

```sh
# From this directory. Starts Prometheus, Grafana and an OTel collector.
docker compose -f ../../docker/docker-compose.yml up -d

mix deps.get
mix run --no-halt
```

Without the collector (Prometheus pull only):

```sh
OTLP=0 mix run --no-halt
# or
mix run --no-halt -- --no-otlp
```

| What | Where |
| --- | --- |
| The app's own exposition | <http://localhost:9568/metrics> |
| Prometheus | <http://localhost:9090> |
| Grafana (anonymous admin) | <http://localhost:3000> |
| Collector's re-exposition of the OTLP push | <http://localhost:8889/metrics> |

Prometheus scrapes both paths: `job="caliper_demo_pull"` is this node's
Prometheus sink, scraped directly; `job="caliper_demo_otlp"` is the same data
pushed over OTLP to the collector and scraped from there. Both should show the
same counters, which is the point of running them side by side.

## What it generates

`Demo.Metrics.Workload` declares everything in one place:

* `[:demo, :http, :stop]` — fake HTTP requests across eight routes, with
  per-route status distributions and lognormal latencies. Three metrics share
  one tag extraction: a counter, a byte sum and a duration histogram.
* `[:demo, :job, :stop]` — a fake job queue: execution time, queue time and
  outcome, plus a polled `job_queue_depth` gauge read straight out of ETS with
  no `:telemetry` round trip.
* `[:demo, :cache, :lookup]` — three cache namespaces with drifting hit ratios.

Every tag domain is enumerated (`values:`), so each scalar series lives in a
dense slab and recording one is a single `:counters.add/3` with an arithmetic
index. `Demo.Metrics` also declares two manual metrics whose handles the
workload processes hoist into their state at `init/1` — the third and fastest
recording shape in `Caliper`'s docs.

`Caliper.Integrations.Beam` adds the VM metrics (memory by kind, run queues,
process and port counts, scheduler utilization, GC counters, uptime).

## Verification

Transcript of an actual run, roughly a minute after `mix run --no-halt`.

The application's own exposition:

```console
$ curl -s http://localhost:9568/metrics | grep demo_http_requests_total | head -8
# HELP demo_http_requests_total HTTP requests served
# TYPE demo_http_requests_total counter
demo_http_requests_total{method="GET",route="/",status="200"} 677
demo_http_requests_total{method="GET",route="/",status="201"} 16
demo_http_requests_total{method="GET",route="/",status="400"} 0
demo_http_requests_total{method="GET",route="/",status="404"} 31
demo_http_requests_total{method="GET",route="/",status="500"} 7
demo_http_requests_total{method="GET",route="/",status="__other__"} 0

$ curl -s http://localhost:9568/metrics | wc -lc
    3553  389021
```

A dense metric materializes its whole declared series space at boot, so series
that have not been observed yet are exported as `0` and the `__other__`
overflow series is always present. That is deliberate: a counter that only
appears once it first fires makes `rate()` start with a gap, and the overflow
series is where any value outside the declared domain lands instead of minting
new cardinality.

Prometheus is scraping both paths — this node directly, and the collector that
this node pushes OTLP to:

```console
$ curl -s 'http://localhost:9090/api/v1/query?query=up{job="caliper_demo_pull"}'
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up",
"instance":"host.docker.internal:9568","job":"caliper_demo_pull","path":"pull"},
"value":[1798238817.131,"1"]}]}}

$ curl -s 'http://localhost:9090/api/v1/query?query=up{job="caliper_demo_otlp"}'
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up",
"instance":"otel-collector:8889","job":"caliper_demo_otlp","path":"otlp"},
"value":[1798238817.156,"1"]}]}}
```

Demo metrics are queryable:

```console
$ curl -s --data-urlencode \
    'query=sum by (status) (rate(demo_http_requests_total{job="caliper_demo_pull"}[1m]))' \
    http://localhost:9090/api/v1/query
{"status":"success","data":{"resultType":"vector","result":[
{"metric":{"status":"200"},"value":[1798238823.143,"218.96329575757574"]},
{"metric":{"status":"201"},"value":[1798238823.143,"9.709755151515152"]},
{"metric":{"status":"400"},"value":[1798238823.143,"1.7578836363636363"]},
{"metric":{"status":"404"},"value":[1798238823.143,"7.148144242424242"]},
{"metric":{"status":"500"},"value":[1798238823.143,"3.588312121212121"]},
{"metric":{"status":"__other__"},"value":[1798238823.143,"0"]}]}}

$ curl -s --data-urlencode \
    'query=sum(rate(demo_cache_lookups_total{result="hit"}[1m])) / sum(rate(demo_cache_lookups_total[1m]))' \
    http://localhost:9090/api/v1/query
{"status":"success","data":{"resultType":"vector","result":[
{"metric":{},"value":[1798238823.184,"0.8319235457837856"]}]}}
```

Latency quantiles work through both representations. The pull path exports the
classic `le` ladder:

```console
$ curl -s --data-urlencode \
    'query=histogram_quantile(0.9, sum by (le) (rate(demo_http_duration_milliseconds_bucket{job="caliper_demo_pull"}[1m])))' \
    http://localhost:9090/api/v1/query
{"status":"success","data":{"resultType":"vector","result":[
{"metric":{},"value":[1798238823.167,"153.66296640989395"]}]}}
```

The OTLP path exports the same distribution losslessly as an exponential
histogram, which Prometheus 3 ingests as a native histogram — note the absence
of `_bucket` and `by (le)`:

```console
$ curl -s --data-urlencode 'query=histogram_quantile(0.9, demo_http_duration_milliseconds)' \
    http://localhost:9090/api/v1/query
{"status":"success","data":{"resultType":"vector","result":[
{"metric":{"job":"demo","method":"POST","route":"/","status":"201"},
 "value":[1798238823.197,"7.862564788362007"]},
{"metric":{"job":"demo","method":"POST","route":"/healthz","status":"200"},
 "value":[1798238823.197,"0.7432270937051302"]},
{"metric":{"job":"demo","method":"GET","route":"/api/v1/users/:id","status":"200"},
 "value":[1798238823.197,"13.202761919850465"]},
{"metric":{"job":"demo","method":"GET","route":"/api/v1/users","status":"500"},
 "value":[1798238823.197,"157.58648490814926"]}]}}
```

`/healthz` at 0.74 ms, user reads at 13 ms, failing writes at 158 ms: the
synthetic workload's per-route latency profiles survive the whole pipeline.
