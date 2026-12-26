defmodule Caliper.Integrations.Plug do
  @moduledoc """
  HTTP server metrics from `Plug.Telemetry` — which is what `Phoenix.Endpoint`
  installs, so this covers a Phoenix endpoint, a bare `Plug.Router`, and
  anything else that plugs `Plug.Telemetry`.

      integration Caliper.Integrations.Plug
      integration Caliper.Integrations.Plug, event_prefix: [:my_app, :plug]

  ## Route resolution

  The `route` tag is the route *template* (`/users/:id`), never the raw path:
  a tag whose value contains an id is a new series per id.

  Resolving it is the expensive part of HTTP instrumentation, and there are two
  independent costs. prom_ex pays both:

    1. It gives each of its three request metrics its own `tag_values`
       function, so `Phoenix.Router.route_info/4` runs **three times per
       request**. Here the `route` tag is declared once for the whole event
       block, so every metric on the event shares one extractor and the route
       is resolved **once per request**.

    2. It re-runs the router match for every request, including the millionth
       request to `/users/42`. Here the `{router, method, path} -> template`
       mapping is memoized in an ETS table, so a repeated path costs one
       `:ets.lookup_element/4`. Only *matched* paths are cached: unmatched ones
       are unbounded by definition, and caching them would turn the cache into
       the cardinality leak it exists to prevent.

  A `Plug.Router` pipeline needs neither — it records the matched template in
  `conn.private.plug_route`, which is read directly.

  Without any router (plain `Plug.Telemetry` in a custom pipeline), the tag
  falls back to the raw request path, and `:max_series` is what bounds it: once
  the cap is hit, further paths fold into the `#{Caliper.overflow_value()}`
  series instead of minting new ones.

  ## Options

    * `:event_prefix` — `Plug.Telemetry` prefix, default `[:phoenix, :endpoint]`
    * `:router` / `:routers` — router module(s) used when the connection does
      not name one (a Phoenix endpoint always does, so this is rarely needed)
    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:buckets` — explicit `le` boundaries for the duration histogram, in the
      duration unit; the default is a base-2 exponential histogram
    * `:additional_tags` — extra tag specs merged into every request metric,
      e.g. `[tenant: [from: [:conn, :assigns, :tenant]]]`
    * `:max_series` — cardinality cap per request metric, default `2_000`
  """

  use Caliper.Integration,
    name: :http,
    requires: Plug,
    prefix: [:http],
    doc_options: [router: MyAppWeb.Router]

  # Phoenix is an optional dependency: a Plug-only application never reaches
  # the router branch, and must still compile without a warning.
  @compile {:no_warn_undefined, Phoenix.Router}

  @cache :caliper_http_routes
  @unmatched "unmatched"

  option(:event_prefix, default: [:phoenix, :endpoint], doc: "Plug.Telemetry event prefix.")
  option(:router, doc: "Router used when the connection does not name one.")
  option(:routers, doc: "Several routers, tried in order. Supersedes :router.")
  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:buckets, doc: "Explicit histogram boundaries, in :duration_unit.")
  option(:additional_tags, default: [], doc: "Extra tag specs for request metrics.")
  option(:max_series, default: 2_000, doc: "Cardinality cap per request metric.")

  event Keyword.fetch!(opts, :event_prefix) ++ [:stop] do
    tag(:method, from: [:conn, :method], values: ~w(GET POST PUT PATCH DELETE HEAD OPTIONS))
    tag(:status, from: [:conn, :status])
    tag(:route, fun: route_extractor(opts))

    counter(:requests,
      tags: Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "HTTP requests served."
    )

    histogram(:duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      buckets: Keyword.get(opts, :buckets),
      tags: Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time from the start of the pipeline to the response being sent."
    )

    # A sum, not a histogram: response size is read as bytes/second on every
    # dashboard that uses it, and a histogram would allocate a bucket array per
    # route/method/status combination to answer a question nobody asks.
    sum(:response_size,
      measure: &__MODULE__.resp_size/2,
      unit: :byte,
      tags: Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Bytes written as response bodies."
    )
  end

  event Keyword.fetch!(opts, :event_prefix) ++ [:exception] do
    tag(:kind, values: [:error, :exit, :throw])
    tag(:reason, fun: &__MODULE__.reason_class/1)

    counter(:exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that raised, exited or threw before a response was sent."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  # Resolved once, at boot. The common case is a bare capture with no
  # environment at all; only an explicitly configured router list needs a
  # closure, and that closure is built here — once — rather than per event.
  defp route_extractor(opts) do
    _cache = ensure_cache()

    case List.wrap(Keyword.get(opts, :routers) || Keyword.get(opts, :router)) do
      [] -> &__MODULE__.route/1
      routers -> fn metadata -> route(routers, metadata) end
    end
  end

  @doc "Route template for one `Plug.Telemetry` event, resolved from the connection."
  @spec route(map()) :: String.t()
  def route(metadata)

  # `Plug.Router` already did the match and recorded the template.
  def route(%{conn: %{private: %{plug_route: {template, _fun}}}}), do: template

  def route(%{conn: %{private: %{phoenix_router: router}} = conn}), do: resolve(router, conn)
  def route(%{conn: conn}), do: conn.request_path
  def route(_metadata), do: @unmatched

  @doc "Route template, falling back to a configured router list."
  @spec route([module()], map()) :: String.t()
  def route(routers, metadata)

  def route(_routers, %{conn: %{private: %{plug_route: {template, _fun}}}}), do: template

  def route(_routers, %{conn: %{private: %{phoenix_router: router}} = conn}),
    do: resolve(router, conn)

  def route(routers, %{conn: conn}), do: first_match(routers, conn)
  def route(_routers, metadata), do: route(metadata)

  defp first_match([], conn), do: conn.request_path

  defp first_match([router | rest], conn) do
    case resolve(router, conn) do
      @unmatched -> first_match(rest, conn)
      template -> template
    end
  end

  defp resolve(router, %{method: method, request_path: path, host: host}) do
    key = {router, method, path}

    case :ets.lookup_element(@cache, key, 2, nil) do
      nil -> resolve_miss(router, method, path, host, key)
      template -> template
    end
  rescue
    # No cache table (the reporter that owns it is gone, or the tag is being
    # used outside one). Correctness does not depend on the memo.
    ArgumentError -> match(router, method, path, host)
  end

  defp resolve_miss(router, method, path, host, key) do
    case match(router, method, path, host) do
      @unmatched ->
        @unmatched

      template ->
        :ets.insert(@cache, {key, template})
        template
    end
  end

  defp match(router, method, path, host) do
    case Phoenix.Router.route_info(router, method, path, host) do
      %{route: template} -> template
      _ -> @unmatched
    end
  end

  @doc "Exception class of a `:reason`, bounded to the module or atom that names it."
  @spec reason_class(map()) :: atom() | String.t()
  def reason_class(%{reason: %module{}}), do: module
  def reason_class(%{reason: reason}) when is_atom(reason), do: reason
  def reason_class(%{reason: {reason, _stack}}) when is_atom(reason), do: reason
  def reason_class(_metadata), do: "unknown"

  @doc "Byte size of the response body, which `Plug.Telemetry` reports before it is sent."
  @spec resp_size(map(), map()) :: non_neg_integer()
  def resp_size(_measurements, %{conn: %{resp_body: body}}) when body != nil,
    do: IO.iodata_length(body)

  # Chunked and file responses have no body on the connection.
  def resp_size(_measurements, _metadata), do: 0

  @doc """
  Number of memoized `{router, method, path}` route lookups.

  Bounded by the number of *matched* paths, which is bounded by the routes the
  router declares.
  """
  @spec route_cache_size() :: non_neg_integer()
  def route_cache_size do
    case :ets.whereis(@cache) do
      :undefined -> 0
      tid -> :ets.info(tid, :size)
    end
  end

  defp ensure_cache do
    :ets.new(@cache, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: :auto
    ])
  rescue
    # Another reporter booted first.
    ArgumentError -> @cache
  end
end
