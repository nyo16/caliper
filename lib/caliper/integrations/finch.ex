defmodule Caliper.Integrations.Finch do
  @moduledoc """
  Outbound HTTP metrics from `Finch.Telemetry`.

      integration Caliper.Integrations.Finch
      integration Caliper.Integrations.Finch, instances: [MyApp.Finch]

  This is the transport view, and it covers [Req](https://hexdocs.pm/req) at
  that level: a Req request is a Finch request, and `Req.new(finch_private: %{...})`
  is how a Req caller supplies the route label described below.

  It is not the whole picture for Req. Retries, redirects and the final status
  all live above Finch, so one slow Req call can appear here as four unrelated
  fast ones. Run `Caliper.Integrations.Req` alongside this for the call-level
  view; that module's docs have the comparison and the ratio to alert on.

  ## What the request span can and cannot tell you

  `[:finch, :request, :stop]` carries `:result`, not a status code. Req drives
  Finch through `Finch.stream_while/5`, so for Req users `:result` is
  `{:ok, <Req's internal accumulator>}` rather than `{:ok, %Finch.Response{}}` —
  an integration that pattern-matches the response struct to read a status
  silently reports nothing for every Req user, and Req's accumulator shape is
  expected to change again.

  So the request span is tagged `result` (`:ok` / `:error`) only, and the status
  code is taken from `[:finch, :recv, :stop]`, where it is a plain
  `metadata.status` integer. `requests` and `responses` are therefore two metric
  families: a request is one `Finch.request/3` call, a response is one wire
  attempt, and with retries above Finch the two diverge. HTTP/2 pools do not
  report a status on `:recv` at all (Finch only puts `:request` and `:name` in
  that event's metadata), so HTTP/2 responses carry an empty `status`.

  ## Cardinality

  `metadata.request` is a `%Finch.Request{}`. `method`, `scheme`, `host` and
  `port` are bounded; **`path` and `query` are not** (`/users/8f3a…`,
  `?token=…`) and are never read here.

  For per-endpoint latency, label the request yourself:

      req = Finch.build(:get, "https://api.example.com/users/\#{id}")
      req = Finch.Request.put_private(req, :caliper_route, "/users/:id")

      # Req
      Req.new(url: ..., finch_private: %{caliper_route: "/users/:id"})

  That value becomes the `route` tag (default `"none"`); the key is configurable
  with `:route_key`. This is what `Finch.Request.put_private/3` exists for, and
  it is the only bounded endpoint label Finch can give you.

  `host` is bounded only when the application calls a fixed set of upstreams. A
  service that fetches user-supplied URLs (webhooks, link previews, SSRF-prone
  proxies) must set `host_tag: false`; `:max_series` is the backstop either way.

  ## Pool metrics

  `Finch.get_pool_status/2` is only populated when the pool was started with
  `start_pool_metrics?: true`, which is **off by default**:

      {Finch,
       name: MyApp.Finch,
       pools: %{"https://api.example.com" => [size: 25, start_pool_metrics?: true]}}

      integration Caliper.Integrations.Finch,
        instances: [{MyApp.Finch, ["https://api.example.com"]}]

  Pools must be named, because Finch has no way to enumerate them: its
  `get_pool_status(name, :default)` form looks up a registry key that no pool
  ever registers under and always answers `{:error, :not_found}` (verified
  against finch 0.25.0), so an integration built on it would silently export
  nothing. Each identifier is whatever `Finch.get_pool_status/2` accepts — a URL
  string, a `{scheme, host, port}` tuple, or a `%Finch.Pool{}`. Listing them is
  also what makes a pool that has not been started yet visible as a gap rather
  than as a missing series.

  Without the flag — or before the instance has started — the measurement
  returns `:skip` and nothing is recorded; no warning, because "not enabled" is
  not a failure.

  `available_connections` counts lazily-uninitialized slots too, so it is free
  *capacity*, not idle sockets. Saturation is `in_use_connections` against the
  configured pool size, and its leading indicator is `queue_duration` below.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:host_tag` — tag by upstream host, default `true`
    * `:route_key` — private key read for the `route` tag, default `:caliper_route`
    * `:additional_tags` — extra tag specs for the request metrics
    * `:max_series` — cardinality cap per metric, default `1_000`
    * `:instances` — `{finch_name, [pool identifier]}` pairs to poll, default `[]`
    * `:poll_rate` — pool poll interval in milliseconds, default `15_000`
  """

  use Caliper.Integration, name: :finch, requires: Finch, prefix: [:finch]

  # Finch is an optional dependency; `requires:` already refuses to build the
  # metrics without it, so the pool call below must not warn when it is absent.
  @compile {:no_warn_undefined, Finch}

  @methods ~w(GET QUERY POST PUT PATCH DELETE HEAD OPTIONS)
  @schemes [:http, :https]
  @kinds [:error, :exit, :throw]
  @unknown "unknown"
  @no_route "none"

  @typedoc "A pool to poll: the Finch instance, the identifier Finch resolves, and its tags."
  @type target :: {atom(), term(), keyword()}

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:host_tag, default: true, doc: "Tag outbound metrics with the upstream host.")
  option(:route_key, default: :caliper_route, doc: "Finch.Request private key for the route tag.")
  option(:additional_tags, default: [], doc: "Extra tag specs for the request metrics.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")
  option(:instances, default: [], doc: "{finch_name, [pool identifier]} pairs to poll.")
  option(:poll_rate, default: 15_000, doc: "Pool poll interval in milliseconds.")

  event [:finch, :request, :stop] do
    tag(:name)
    tag(:method, from: [:request, :method], values: @methods)
    tag(:result, fun: &__MODULE__.result/1, values: [:ok, :error])

    counter(:requests,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests issued through Finch, counted once per Finch.request/3 call."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "End-to-end time of a Finch request, including queueing and connecting."
    )
  end

  event [:finch, :request, :exception] do
    tag(:name)
    tag(:method, from: [:request, :method], values: @methods)
    tag(:kind, values: @kinds)
    tag(:reason, fun: &__MODULE__.reason_class/1)

    # A pool checkout timeout raises out of `[:finch, :queue, :exception]` and
    # propagates through the request span, so it lands here. There is no
    # separate queue-exception metric: it would double-count the same failure.
    counter(:request_exceptions,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that raised, exited or threw instead of returning a result."
    )
  end

  event [:finch, :queue, :stop] do
    tag(:name)

    histogram(:queue_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      # A warm pool hands over a connection in microseconds. The default
      # millisecond floor of 0.1 would collapse every healthy checkout into the
      # first bucket, hiding the onset of saturation — the one thing this
      # histogram exists to show.
      range: queue_range(opts),
      tags: upstream_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent waiting for a connection from the pool. This is pool saturation."
    )

    histogram(:queue_idle_time,
      measure: :idle_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: upstream_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "How long the checked-out connection had been idle. Low values mean a hot pool."
    )
  end

  event [:finch, :connect, :stop] do
    tag(:name)
    tag(:scheme, values: @schemes)

    histogram(:connect_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: conn_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time to open a new connection, including the TLS handshake."
    )
  end

  # No measurements on this event at all, which is exactly what a bare counter
  # wants: the observe path never looks at the measurement map.
  event [:finch, :reused_connection] do
    tag(:name)
    tag(:scheme, values: @schemes)

    counter(:reused_connections,
      tags: conn_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Checkouts served by an existing connection. Against connect_duration_count, the reuse rate."
    )
  end

  event [:finch, :recv, :stop] do
    tag(:name)
    tag(:status)

    counter(:responses,
      tags: upstream_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Responses received, one per wire attempt, by status code."
    )

    histogram(:recv_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: upstream_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time to receive a full response once the request had been sent."
    )
  end

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:pool_connections,
      measure: {__MODULE__, :pool_connections, [pool_targets(opts)]},
      tags: [:name, :scheme, :host, :port, :index, kind: ~w(available in_use)],
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "HTTP/1 pool slots by state. `available` includes slots not yet connected."
    )

    gauge(:pool_in_flight_requests,
      measure: {__MODULE__, :pool_in_flight_requests, [pool_targets(opts)]},
      tags: [:name, :scheme, :host, :port, :index],
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Streams currently multiplexed on an HTTP/2 pool connection."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  # Built once per declaration at boot. Metrics whose tag specs compare equal
  # share one extractor at runtime, so repeating this across a block costs
  # nothing on the observe path.
  defp request_tags(opts) do
    route = [
      route: [from: [:request, :private, Keyword.fetch!(opts, :route_key)], default: @no_route]
    ]

    request_host(opts) ++ route ++ Keyword.fetch!(opts, :additional_tags)
  end

  defp upstream_tags(opts), do: request_host(opts)

  defp request_host(opts) do
    if Keyword.fetch!(opts, :host_tag), do: [host: [from: [:request, :host]]], else: []
  end

  # Connection events carry scheme/host/port at the top level, not a request.
  defp conn_tags(opts) do
    if Keyword.fetch!(opts, :host_tag), do: [host: [from: :host]], else: []
  end

  # Three decades below the default floor for whatever unit was chosen, rather
  # than a second table of magic numbers to keep in step with it.
  defp queue_range(opts) do
    {floor, ceiling} = Caliper.Histogram.default_range(Keyword.fetch!(opts, :duration_unit))
    {floor / 1_000, ceiling}
  end

  @doc "Outcome of a Finch request span, derived from `:result` without assuming its payload."
  @spec result(map()) :: :ok | :error | String.t()
  def result(metadata)

  def result(%{result: {:ok, _payload}}), do: :ok
  def result(%{result: {:error, _reason}}), do: :error

  # `Finch.stream_while/5` reports failure as `{:error, exception, acc}` —
  # three elements, not two — and it is the call Req makes, so without this
  # clause every failed Req request lands on `result="unknown"`: precisely the
  # requests the metric exists to count. Verified against finch 0.25.0.
  def result(%{result: {:error, _reason, _acc}}), do: :error
  def result(%{result: {:ok, _payload, _acc}}), do: :ok

  def result(_metadata), do: @unknown

  @doc "Exception class of a `:reason`, bounded to the module or atom that names it."
  @spec reason_class(map()) :: atom() | String.t()
  def reason_class(%{reason: %module{}}), do: module
  def reason_class(%{reason: reason}) when is_atom(reason), do: reason
  def reason_class(%{reason: {reason, _stack}}) when is_atom(reason), do: reason
  def reason_class(_metadata), do: @unknown

  # ---------------------------------------------------------------------------
  # Pool measurements
  # ---------------------------------------------------------------------------

  @doc """
  HTTP/1 pool slots for every polled pool, as `available` and `in_use`.

  Returns `:skip` when no pool reports metrics — which is the default, since
  `start_pool_metrics?` is off unless the pool opts in.
  """
  @spec pool_connections([target()]) :: [{keyword(), number()}] | :skip
  def pool_connections(targets), do: collect(targets, &http1_rows/2)

  @doc "HTTP/2 in-flight streams for every polled pool, or `:skip`."
  @spec pool_in_flight_requests([target()]) :: [{keyword(), number()}] | :skip
  def pool_in_flight_requests(targets), do: collect(targets, &http2_rows/2)

  defp collect(targets, rows) do
    case Enum.flat_map(targets, &status_rows(&1, rows)) do
      [] -> :skip
      measurements -> measurements
    end
  end

  defp status_rows({name, identifier, tags}, rows) do
    # `get_pool_status/2` already answers `{:error, :not_found}` for an instance
    # that is not running and for a pool started without `start_pool_metrics?`,
    # so both degrade to "nothing to record" without a guard of our own.
    case Finch.get_pool_status(name, identifier) do
      {:ok, metrics} -> Enum.flat_map(metrics, &rows.(&1, tags))
      {:error, _not_found} -> []
    end
  end

  # Matched structurally rather than by struct name: `Finch.HTTP1.PoolMetrics`
  # is an optional dependency's module, and a struct pattern would be a compile
  # error — not a warning — in a project without Finch.
  defp http1_rows(
         %{pool_index: index, available_connections: free, in_use_connections: busy},
         tags
       ) do
    [
      {[{:index, index}, {:kind, "available"} | tags], free},
      {[{:index, index}, {:kind, "in_use"} | tags], busy}
    ]
  end

  defp http1_rows(_http2, _tags), do: []

  defp http2_rows(%{pool_index: index, in_flight_requests: in_flight}, tags) do
    [{[{:index, index} | tags], in_flight}]
  end

  defp http2_rows(_http1, _tags), do: []

  # Resolved once, at boot: the identifier is passed to Finch untouched, and the
  # tags it implies are built here rather than per poll.
  defp pool_targets(opts) do
    for {name, identifiers} <- Keyword.fetch!(opts, :instances),
        identifier <- List.wrap(identifiers) do
      {name, identifier, pool_tags(name, identifier)}
    end
  end

  defp pool_tags(name, url) when is_binary(url) do
    uri = URI.parse(url)
    pool_tags(name, {scheme(uri.scheme), uri.host, uri.port})
  end

  defp pool_tags(name, {scheme, host, port}), do: pool_tags(name, {scheme, host, port, :default})

  defp pool_tags(name, {scheme, host, port, _tag}) do
    [name: name, scheme: scheme, host: host_label(host), port: port]
  end

  defp pool_tags(name, %{scheme: scheme, host: host, port: port}) do
    [name: name, scheme: scheme, host: host_label(host), port: port]
  end

  defp scheme("https"), do: :https
  defp scheme("http"), do: :http
  defp scheme(other), do: other

  # Unix-socket pools carry `{:local, path}` as their host.
  defp host_label(host) when is_binary(host), do: host
  defp host_label(host), do: inspect(host)
end
