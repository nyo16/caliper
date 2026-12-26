defmodule Caliper.Integrations.Phoenix do
  @moduledoc """
  Phoenix metrics: router dispatch, the whole endpoint pipeline, error
  rendering, channels and sockets.

      integration Caliper.Integrations.Phoenix

  ## Why this and not only `Caliper.Integrations.Plug`

  `route` is the only *bounded* HTTP label in the stack, and
  `[:phoenix, :router_dispatch, :stop]` is the only place it arrives for free:
  Phoenix puts the matched template straight into the event metadata.
  `Caliper.Integrations.Plug` sits on `Plug.Telemetry` in the endpoint, which
  fires *around* the router, so it has to re-run `Phoenix.Router.route_info/4`
  (memoized, but still a match) to recover the same string.

  Which to enable:

    * **Phoenix app, Phoenix router** — this integration alone. `route` comes
      from metadata, `pipeline_duration` covers what `Plug.Telemetry` measured,
      and nothing runs the router twice.
    * **Plug-only app, or a Phoenix endpoint whose interesting traffic never
      reaches the router** (a `Plug.Router` mounted via `forward`, a CDN health
      check short-circuited by an earlier plug) — `Caliper.Integrations.Plug`
      alone.
    * **Both** — only when you want per-route *plus* per-endpoint-prefix
      request counts. The two produce distinct families (`caliper_http_*` and
      `caliper_phoenix_*`) from the same `[:phoenix, :endpoint, :stop]` event,
      so requests are counted twice across the two names; that is intentional,
      not a bug, but it is also rarely what anyone wants.

  ## The router/endpoint delta

  `request_duration` is measured by the router, around dispatch only.
  `pipeline_duration` is measured by `Plug.Telemetry` in the endpoint, around
  everything. `pipeline_duration - request_duration` is the cost of the plugs
  that run before the router: session, parsers, static, CORS, auth. It is the
  one number that tells you whether a latency regression is in your controller
  or in your middleware, and no single metric in prom_ex exposes it.

  `pipeline_duration` is deliberately **not** tagged by route. Resolving the
  route at endpoint level means re-running the router match (see
  `Caliper.Integrations.Plug`), and the metric's whole purpose is an aggregate
  comparison against the router's own timing.

  ## Errors

  `errors_rendered` comes from `[:phoenix, :error_rendered]`, which fires for
  responses the router never dispatched — a 404 on an unmatched path, a 500
  rendered by the error view. Those requests emit no `router_dispatch` event at
  all, so a dashboard built only on `requests` reports a healthy service while
  every request 404s.

  ## Channels and sockets

  `channel`, `transport`, `result` and `user_socket` are all module atoms or
  closed atom domains. The channel *topic* is not exported: `"room:" <> id` is
  one series per room.

  The channel `event` name is app-defined *and client-controlled*: a client may
  push any name it likes. By default `:max_series` is the bound, which means a
  hostile or buggy client gets to mint series up to the cap before anything
  folds. Pass `:channel_events` with the names your channels actually handle
  and everything else collapses into `#{Caliper.overflow_value()}` on arrival,
  so the cap is never approached.

  ## Options

    * `:endpoint_prefix` — `Plug.Telemetry` prefix configured in the endpoint,
      default `[:phoenix, :endpoint]`
    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:channel_events` — allow-list of `handle_in` event names, e.g.
      `~w(new_msg typing)`; default `:all`, which falls back to `:max_series`
    * `:max_series` — cardinality cap per metric, default `2_000`
  """

  use Caliper.Integration, name: :phoenix, requires: Phoenix, prefix: [:phoenix]

  @methods ~w(GET POST PUT PATCH DELETE HEAD OPTIONS)
  @kinds [:error, :exit, :throw]
  @results [:ok, :error]
  @transports [:websocket, :longpoll]

  option(:endpoint_prefix, default: [:phoenix, :endpoint], doc: "Plug.Telemetry event prefix.")
  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:channel_events, default: :all, doc: "Allow-list of channel handle_in event names.")
  option(:max_series, default: 2_000, doc: "Cardinality cap per metric.")

  # ---------------------------------------------------------------------------
  # HTTP
  # ---------------------------------------------------------------------------

  event [:phoenix, :router_dispatch, :stop] do
    # `:route` is the template Phoenix already matched. No router re-entry, no
    # memo table, no `request_path` anywhere near a label.
    tag(:route)
    tag(:method, from: [:conn, :method], values: @methods)
    tag(:status, from: [:conn, :status])

    counter(:requests,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests dispatched by the router."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in the pipeline and controller the router dispatched to."
    )
  end

  event [:phoenix, :router_dispatch, :exception] do
    # The router merges the dispatch metadata into the exception event, so
    # `:route` is present here too — the docs list only conn/kind/reason.
    tag(:route)
    tag(:kind, values: @kinds)
    tag(:reason, fun: &__MODULE__.reason_class/1)

    counter(:request_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Dispatched requests that raised, exited or threw."
    )
  end

  event Keyword.fetch!(opts, :endpoint_prefix) ++ [:stop] do
    tag(:method, from: [:conn, :method], values: @methods)
    tag(:status, from: [:conn, :status])

    histogram(:pipeline_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time from the first endpoint plug to the response being sent, router included."
    )
  end

  event [:phoenix, :error_rendered] do
    tag(:status)
    tag(:kind, values: @kinds)

    counter(:errors_rendered,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Responses produced by the error view, including routes that never matched."
    )
  end

  # ---------------------------------------------------------------------------
  # Sockets and channels
  # ---------------------------------------------------------------------------

  event [:phoenix, :socket_connected] do
    tag(:transport, values: @transports)
    tag(:result, values: @results)
    tag(:user_socket)

    counter(:socket_connections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Socket connection attempts. A rising error share is an auth regression."
    )

    histogram(:socket_connect_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in the socket's connect/3 callback."
    )
  end

  event [:phoenix, :channel_joined] do
    # The channel module, not the topic: `"room:" <> id` is a series per room.
    tag(:channel, from: [:socket, :channel])
    tag(:result, values: @results)

    counter(:channel_joins,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Channel join attempts."
    )

    histogram(:channel_join_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in join/3, which blocks the client until it returns."
    )
  end

  event [:phoenix, :channel_handled_in] do
    tag(:channel, from: [:socket, :channel])
    tag(:event, channel_event_tag(opts))

    counter(:channel_messages,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages handled by handle_in/3."
    )

    histogram(:channel_message_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in handle_in/3."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  # Resolved once, at boot: the allow-list becomes a `MapSet` captured by a
  # single closure, not a list walked per event. Declaring `values:` alone
  # would not bound anything — a domain is only enforced by storage when
  # *every* tag on the metric is enumerated, and `channel` is a module atom
  # that cannot be enumerated at compile time. So the fold happens here.
  defp channel_event_tag(opts) do
    case Keyword.fetch!(opts, :channel_events) do
      :all ->
        [default: "unknown"]

      events when is_list(events) ->
        allowed = MapSet.new(events)
        [values: events, fun: fn metadata -> allowed_event(allowed, metadata) end]
    end
  end

  @doc "A channel event name if the allow-list contains it, the overflow value otherwise."
  @spec allowed_event(MapSet.t(), map()) :: String.t()
  def allowed_event(allowed, metadata)

  def allowed_event(allowed, %{event: event}) do
    if MapSet.member?(allowed, event), do: event, else: Caliper.overflow_value()
  end

  def allowed_event(_allowed, _metadata), do: Caliper.overflow_value()

  @doc """
  Exception class of a `router_dispatch` failure, bounded to the module or atom
  that names it.

  Phoenix wraps a raise from a controller in a `Plug.Conn.WrapperError`, so the
  useful class is one level in. Matching on `:__struct__` rather than the struct
  itself keeps `Plug` an optional compile-time dependency.
  """
  @spec reason_class(map()) :: atom() | String.t()
  def reason_class(metadata)

  def reason_class(%{reason: %{__struct__: Plug.Conn.WrapperError, reason: reason}}),
    do: class(reason)

  def reason_class(%{reason: reason}), do: class(reason)
  def reason_class(_metadata), do: "unknown"

  defp class(%module{}), do: module
  defp class(reason) when is_atom(reason), do: reason
  defp class({reason, _stack}) when is_atom(reason), do: reason
  defp class(_reason), do: "unknown"
end
