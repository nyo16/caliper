defmodule Caliper.Integrations.Req do
  @moduledoc """
  Outbound HTTP metrics at the Req call level.

      integration Caliper.Integrations.Req

  Req publishes no telemetry of its own, so this integration consumes the
  events `Caliper.Req` emits. Attaching the plugin is required:

      Req.new(base_url: "https://api.stripe.com")
      |> Caliper.Req.attach(client: "stripe")

  `Caliper.Req` documents what the events mean and why the labels are frozen
  before the adapter runs. The short version: one event per `Req.request/1`,
  covering every retry and redirect, so this is the client-side SLI.

  ## Pair it with the Finch integration

  Run both. They measure different things and the difference is the signal:

      integration Caliper.Integrations.Req
      integration Caliper.Integrations.Finch

  | | `Caliper.Integrations.Req` | `Caliper.Integrations.Finch` |
  | --- | --- | --- |
  | One observation is | one `Req.request/1` | one wire attempt |
  | Duration covers | encode, retries, backoff sleeps, redirects | a single attempt |
  | Status | always, from `%Req.Response{}` | HTTP/1 only, per attempt |
  | Route label | automatic from `path_params` | caller must set `:finch_private` |
  | Sees pool queueing | no | yes |

      # Attempts per logical call. Climbs before an upstream fails outright.
      rate(finch_requests_total[5m]) / rate(req_requests_total[5m])

  ## Cardinality

  `client`, `method` and `route` are bounded by the application. `host` is
  bounded only when the upstreams are fixed; a client that fetches
  user-supplied URLs must set `host_tag: false`. `status` is bounded by HTTP.
  `:max_series` is the backstop for all of them, and anything beyond it folds
  into `__other__` rather than growing the table.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:host_tag` — tag by upstream host, default `true`
    * `:additional_tags` — extra tag specs for every metric
    * `:max_series` — cardinality cap per metric, default `1_000`
  """

  use Caliper.Integration, name: :req, requires: Req, prefix: [:req]

  @methods ~w(GET POST PUT PATCH DELETE HEAD OPTIONS)

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:host_tag, default: true, doc: "Tag outbound metrics with the upstream host.")
  option(:additional_tags, default: [], doc: "Extra tag specs for every metric.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")

  event [:caliper, :req, :stop] do
    tag(:client)
    tag(:method, values: @methods)
    tag(:route)
    tag(:status)

    counter(:requests,
      tags: tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests completed, counted once per Req.request/1 call, by final status."
    )

    histogram(:duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Total time a Req call took, including retries, backoff sleeps and redirects."
    )

    # Sums rather than counters: the measurement is a hop count that is zero
    # for a healthy call, so `rate()` over it reads directly as hops/second
    # and `increase(retries)/increase(requests)` as retries per call. A counter
    # would only tell you a call happened.
    sum(:retries,
      measure: :retries,
      tags: tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Retries performed by Req.Steps.retry/1. Against `requests`, retries per call."
    )

    sum(:redirects,
      measure: :redirects,
      tags: tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Redirects followed by Req.Steps.redirect/1. Against `requests`, hops per call."
    )
  end

  event [:caliper, :req, :exception] do
    tag(:client)
    tag(:method, values: @methods)
    tag(:route)
    tag(:kind, values: [:error])
    tag(:reason)

    # Reached only after `Req.Steps.retry/1` has given up, so this counts calls
    # that failed, not attempts that failed. `finch_request_exceptions_total`
    # counts the attempts.
    counter(:exceptions,
      tags: tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Calls that ended in a transport exception after retries were exhausted."
    )

    histogram(:exception_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent before a call gave up. Dominated by retry backoff, not by the network."
    )
  end

  # Built once per declaration at boot; equal tag specs share one extractor at
  # runtime, so repeating this across the block costs nothing when observing.
  defp tags(opts) do
    host = if Keyword.fetch!(opts, :host_tag), do: [:host], else: []

    host ++ Keyword.fetch!(opts, :additional_tags)
  end
end
