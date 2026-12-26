defmodule Demo.Metrics.Workload do
  @moduledoc """
  Every metric the synthetic workload produces, declared in one place.

  Note what is *not* here: no `tag_values` closure, no `Event.build/2` wrapper,
  no repetition of `tags:` per metric. Tags are declared once per event and
  shared by every metric in the block, which is also the shape the runtime makes
  fastest — one extractor, one tuple, read by all three metrics.
  """

  use Caliper.Integration, name: :workload, prefix: []

  @routes [
    "/",
    "/articles",
    "/articles/:id",
    "/api/v1/users",
    "/api/v1/users/:id",
    "/api/v1/search",
    "/uploads/:id",
    "/healthz"
  ]

  @queues ~w(default mailers media)
  @workers ~w(Demo.Worker.Mail Demo.Worker.Thumbnail Demo.Worker.Reindex)
  @caches ~w(sessions rendered_pages feature_flags)

  option(:routes, default: @routes, doc: "Routes the fake router can match.")
  option(:queues, default: @queues, doc: "Fake job queues.")

  # Every tag domain is enumerated, so all four scalar metrics below live in a
  # dense slab: recording one is a single `:counters.add/3` with an arithmetic
  # index, and the series count is bounded by construction rather than by hope.
  event [:demo, :http, :stop] do
    tag(:method, values: ~w(GET POST PUT DELETE))
    tag(:route, values: Keyword.fetch!(opts, :routes))
    tag(:status, values: [200, 201, 400, 404, 500])

    counter(:http_requests, doc: "HTTP requests served")

    sum(:http_response_bytes,
      measure: :resp_bytes,
      unit: :byte,
      doc: "Response bytes written"
    )

    histogram(:http_duration,
      measure: :duration,
      unit: {:native, :millisecond},
      doc: "End-to-end request duration"
    )
  end

  event [:demo, :job, :stop] do
    tag(:queue, values: Keyword.fetch!(opts, :queues))
    tag(:worker, values: @workers)
    tag(:state, values: ~w(success failure snoozed))

    counter(:jobs_executed, doc: "Jobs executed")

    histogram(:job_duration,
      measure: :duration,
      unit: {:native, :millisecond},
      doc: "Job execution time"
    )

    histogram(:job_queue_time,
      measure: :queue_time,
      unit: {:native, :millisecond},
      doc: "Time a job spent waiting in its queue"
    )
  end

  event [:demo, :cache, :lookup] do
    tag(:cache, values: @caches)
    tag(:result, values: ~w(hit miss))

    counter(:cache_lookups, doc: "Cache lookups by outcome")
  end

  # Polled straight into storage: no `:telemetry` round trip, so no event
  # dispatch, measurement map or metadata map per poll.
  poll every: 2_000 do
    gauge(:job_queue_depth,
      measure: {Demo.Workload.Jobs, :queue_depths, []},
      tags: [:queue],
      doc: "Jobs waiting in each queue"
    )
  end
end

defmodule Demo.Metrics do
  @moduledoc """
  The demo's reporter.

  Both sinks read the same storage, so running the Prometheus pull endpoint and
  the OTLP push exporter side by side costs nothing extra per event. That is the
  point of the comparison the docker stack sets up: Prometheus scrapes this node
  directly *and* scrapes the collector that this node pushes to, and both paths
  show the same numbers.
  """

  use Caliper, otp_app: :demo

  integration(Caliper.Integrations.Beam, poll_rate: 5_000)

  # The platform set: signals no other BEAM metrics library exports.
  integration(Caliper.Integrations.Logger, poll_rate: 5_000)
  integration(Caliper.Integrations.Allocators, poll_rate: 15_000)
  integration(Caliper.Integrations.Distribution, poll_rate: 10_000)

  # The call-level and transport-level views of the same outbound requests.
  # Their ratio is the retry rate.
  integration(Caliper.Integrations.Req)
  integration(Caliper.Integrations.Finch)

  # LLM metrics. The demo synthesises the events these read rather than
  # calling a real provider — see `Demo.Workload.LLM`.
  integration(Caliper.Integrations.ReqLLM)
  integration(Caliper.Integrations.LangChain)
  integration(Caliper.Integrations.Nous)

  integration(Demo.Metrics.Workload)

  # `Demo.Application` may replace this list at boot (see `--no-otlp`).
  sink(Caliper.Sink.Prometheus, port: 9568)

  sink(Caliper.Sink.OTLP,
    endpoint: "http://localhost:4318",
    export_interval: 5_000,
    temporality: :cumulative
  )

  # Manual instrumentation. The generated accessors
  # (`Demo.Metrics.workload_ticks/1`) return a handle — into the dense slab for
  # the counter, into its own `:atomics` array for the histogram — which the
  # workload processes resolve once and keep in their state.
  counter(:workload_ticks,
    doc: "Workload ticks emitted",
    tags: [component: ~w(http jobs cache)]
  )

  histogram(:workload_batch_size,
    doc: "Events emitted per workload tick",
    tags: [component: ~w(http jobs cache)],
    buckets: [1, 2, 5, 10, 20, 50, 100]
  )
end
