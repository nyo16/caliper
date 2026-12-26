defmodule Caliper.Integrations.Cowboy do
  @moduledoc """
  HTTP metrics from `cowboy_telemetry`'s `[:cowboy, :request, *]` events.

      integration Caliper.Integrations.Cowboy

  ## Who needs this

  Bandit has been the Phoenix default since 1.7.11, so this is for existing
  Cowboy deployments and for raw `:cowboy` servers, not for new applications.

  The wiring is already done for most of them: `plug_cowboy` **2.4.0 and later
  adds `cowboy_telemetry` as a dependency and installs `cowboy_telemetry_h` by
  default** — it is opt-*out* (`stream_handlers: [:cowboy_stream_h]`), not
  opt-in. Two ways to lose the events anyway:

    * setting `:stream_handlers` yourself without putting `cowboy_telemetry_h`
      first, which silently drops every event below;
    * running Cowboy directly, where you must pass
      `stream_handlers => [cowboy_telemetry_h, cowboy_stream_h]` yourself.

  `plug_cowboy` 2.2.x shipped a telemetry branch that was retired as broken;
  require 2.4.0 or later.

  ## What this adds over `Caliper.Integrations.Plug`

    * **`early_errors`** — malformed request lines, oversized headers, bad
      `Host`. Cowboy answers these itself, before any stream handler runs a
      plug, so `Plug.Telemetry` never fires and a plug-level dashboard shows a
      quiet, healthy server while clients are being rejected. This is a single
      event, not a span: it has no duration, and counting requests from `:stop`
      alone misses it entirely.
    * **Body sizes** — `request_body_bytes` and `response_body_bytes`, octets
      excluding framing.
    * **Sub-phase durations** — `request_body_duration` separates "waiting on
      the client to finish uploading" from handler time; `response_duration`
      separates "writing the response" from producing it. A rising
      `request_body_duration` with flat `request_duration` is a slow-client or
      slowloris signature, not an application regression.

  ## Cardinality

  `ref` is the Ranch listener name, which is fixed by your configuration.
  `method` and `resp_status` come off the Cowboy request map. The request path
  and query string are never read: `req.path` is per-request by definition.

  Error classes are the atoms Cowboy uses for stream termination
  (`:socket_error`, `:connection_error`, `:protocol_error`, …), never the
  human-readable string that accompanies them.

  ## Where the handler runs

  `cowboy_telemetry` dispatches from the **connection** process, not the request
  process. Nothing here depends on process state, but it does mean logger
  metadata and any process-dictionary context set by your plugs is not visible
  to these events.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:max_series` — cardinality cap per metric, default `1_000`
  """

  # The emitting module is the stream handler itself; the `cowboy_telemetry`
  # application ships no module of that name, so requiring it would fail for
  # every correctly configured server.
  use Caliper.Integration,
    name: :cowboy,
    requires: :cowboy_telemetry_h,
    prefix: [:cowboy]

  @methods ~w(GET POST PUT PATCH DELETE HEAD OPTIONS unknown)
  @kinds [:error, :exit, :throw]
  @error_types [:socket_error, :connection_error]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")

  event [:cowboy, :request, :stop] do
    tag(:ref)
    tag(:method, from: [:req, :method], default: "unknown", values: @methods)
    tag(:status, from: :resp_status, default: "unknown")

    counter(:requests,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that reached a stream handler and terminated."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time from the request being received to the stream terminating."
    )

    histogram(:request_body_duration,
      measure: :req_body_duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent reading the request body, which is time spent waiting on the client."
    )

    histogram(:response_duration,
      measure: :resp_duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent writing the response body to the socket."
    )

    sum(:request_body_bytes,
      measure: :req_body_length,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Request body octets received, excluding framing."
    )

    sum(:response_body_bytes,
      measure: :resp_body_length,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Response body octets sent, excluding framing."
    )
  end

  # A second block on the same event: `keep` is per block, and this family must
  # see only the aborted requests. Metrics are grouped by event name, so the
  # handler still runs once per request.
  event [:cowboy, :request, :stop] do
    keep(&__MODULE__.errored?/1)

    tag(:ref)
    tag(:error, fun: &__MODULE__.error_class/1, values: @error_types)

    counter(:request_errors,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests terminated by the client or the socket before a response was sent."
    )
  end

  event [:cowboy, :request, :exception] do
    tag(:ref)
    tag(:kind, values: @kinds)
    tag(:reason, fun: &__MODULE__.reason_class/1)

    counter(:request_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests whose process exited abnormally."
    )
  end

  event [:cowboy, :request, :early_error] do
    tag(:ref)
    tag(:status, from: :resp_status, default: "unknown")
    tag(:reason, fun: &__MODULE__.reason_class/1)

    counter(:early_errors,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Malformed requests Cowboy rejected before any stream handler ran."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  @doc "Whether a `:stop` event carries a stream termination reason."
  @spec errored?(map()) :: boolean()
  def errored?(metadata), do: is_map_key(metadata, :error)

  @doc """
  Class of a stream termination reason, e.g. `:socket_error`.

  Cowboy reports `{type, specific, human_readable}`; only the leading atom is
  exported, since the third element is a free-form message.
  """
  @spec error_class(map()) :: atom() | String.t()
  def error_class(metadata)

  def error_class(%{error: {type, _specific, _message}}) when is_atom(type), do: type
  def error_class(%{error: type}) when is_atom(type) and type != nil, do: type
  def error_class(_metadata), do: "unknown"

  @doc """
  Class of an exception or early-error reason.

  For `{:connection_error, :protocol_error, _}` this is `:protocol_error`: the
  specific atom is the diagnostic one and Cowboy draws it from a fixed set.
  """
  @spec reason_class(map()) :: atom() | module() | String.t()
  def reason_class(metadata)

  def reason_class(%{reason: {_type, specific, _message}}) when is_atom(specific), do: specific
  def reason_class(%{reason: %module{}}), do: module
  def reason_class(%{reason: reason}) when is_atom(reason) and reason != nil, do: reason
  def reason_class(_metadata), do: "unknown"
end
