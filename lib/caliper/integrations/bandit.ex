defmodule Caliper.Integrations.Bandit do
  @moduledoc """
  HTTP and WebSocket metrics from Bandit's own spans.

      integration Caliper.Integrations.Bandit

  ## What this adds over `Caliper.Integrations.Plug`

  Request latency and status are measured by `Plug.Telemetry` too, and by
  `[:phoenix, :router_dispatch, :stop]` with a better label. Three things are
  only visible here:

    * **Bytes on the wire.** `request_body_bytes` and `response_body_bytes` are
      octet counts taken by the server, after compression and without framing.
      Nothing else in the Elixir ecosystem exports them.
    * **Compression effectiveness.** `uncompressed_response_bytes` and
      `compressed_response_bytes` are recorded *only* for responses Bandit
      actually compressed, so

          sum(rate(caliper_bandit_uncompressed_response_bytes_total[5m]))
          / sum(rate(caliper_bandit_compressed_response_bytes_total[5m]))

      is an exact compression ratio. Dividing by `response_body_bytes` instead
      would be wrong — that one includes uncompressed responses.
    * **Requests that never reached a plug.** A malformed request line or
      oversized headers end the span with an `:error` and no `conn` at all;
      `Plug.Telemetry` is never invoked for those. They land in
      `request_errors`.

  Enable this *and* a route-aware integration: Bandit has no view of the router,
  so `route` cannot come from here.

  ## Two traps this handles

  Bandit **1.4.0 removed** `method`, `request_target` and `status` from request
  metadata — they are read off `metadata.conn` instead. An integration ported
  from a pre-1.4 event shape silently records nothing.

  `metadata.conn` is **absent** whenever Bandit could not build a connection,
  which is exactly the error path worth measuring. Every tag here is a nested
  `from:` path with a default, so a missing `:conn` costs one failed map match
  and tags the series `"unknown"` rather than crashing the handler — a raising
  handler is detached by `:telemetry`, taking every other metric on the event
  with it.

  `metadata.error` is a free-form message string built with `inspect/1`
  ("Request line HTTP error: ..."), so it is **not** a label; `request_errors`
  is tagged by `plug` only.

  ## WebSockets

  The `:stop` event carries 24 frame measurements — six frame types times
  count/bytes times send/receive. They are aggregated into four metrics here.
  Exporting all 24 would be 24 series per `websock` module to answer a question
  nobody asks; ping/pong/continuation framing matters in aggregate or not at
  all.

  Note that frame counters double-counted received wire frames before Bandit
  1.12.5.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:max_series` — cardinality cap per metric, default `2_000`
  """

  use Caliper.Integration, name: :bandit, requires: Bandit, prefix: [:bandit]

  # "unknown" is in the domain rather than outside it: the no-conn path is a
  # real, interesting case, and folding it into `__other__` would hide it next
  # to genuine cardinality overflow.
  @methods ~w(GET POST PUT PATCH DELETE HEAD OPTIONS unknown)

  # Bandit maps `:error` to `:exit` for backwards compatibility, but older
  # versions and `throw` both still arrive.
  @kinds [:error, :exit, :throw]

  @frame_types [:text, :binary, :ping, :pong, :connection_close, :continuation]

  @recv_frame_counts Enum.map(@frame_types, &:"recv_#{&1}_frame_count")
  @send_frame_counts Enum.map(@frame_types, &:"send_#{&1}_frame_count")
  @recv_frame_bytes Enum.map(@frame_types, &:"recv_#{&1}_frame_bytes")
  @send_frame_bytes Enum.map(@frame_types, &:"send_#{&1}_frame_bytes")

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 2_000, doc: "Cardinality cap per metric.")

  # ---------------------------------------------------------------------------
  # Requests
  # ---------------------------------------------------------------------------

  event [:bandit, :request, :stop] do
    tag(:plug, fun: &__MODULE__.plug_module/1)
    tag(:method, from: [:conn, :method], default: "unknown", values: @methods)
    tag(:status, from: [:conn, :status], default: "unknown")

    counter(:requests,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests served, including those that ended without a response."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time from the first byte of the request line to the last byte of the response."
    )

    sum(:request_body_bytes,
      measure: :req_body_bytes,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Request body octets read off the socket, excluding framing."
    )

    sum(:response_body_bytes,
      measure: :resp_body_bytes,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Response body octets written to the socket, after compression."
    )

    sum(:uncompressed_response_bytes,
      measure: :resp_uncompressed_body_bytes,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Original body octets of compressed responses, before compression."
    )

    sum(:compressed_response_bytes,
      measure: &__MODULE__.compressed_body_bytes/1,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Wire octets of compressed responses. The denominator of the compression ratio."
    )
  end

  # A second block on the same event: `keep` is per block, and this family must
  # see only the failed requests. The handler still runs once per request —
  # metrics are grouped by event name, not by declaration site.
  event [:bandit, :request, :stop] do
    keep(&__MODULE__.errored?/1)

    tag(:plug, fun: &__MODULE__.plug_module/1)

    counter(:request_errors,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that ended in a protocol or transport error instead of a response."
    )
  end

  event [:bandit, :request, :exception] do
    tag(:plug, fun: &__MODULE__.plug_module/1)
    tag(:kind, values: @kinds)
    tag(:exception, fun: &__MODULE__.exception_class/1)

    counter(:request_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests whose handler raised, exited or threw."
    )
  end

  # ---------------------------------------------------------------------------
  # WebSockets
  # ---------------------------------------------------------------------------

  event [:bandit, :websocket, :start] do
    tag(:websock)

    counter(:websocket_sessions_started,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "WebSocket sessions opened. Minus sessions ended, this is the live session count."
    )
  end

  event [:bandit, :websocket, :stop] do
    tag(:websock)

    counter(:websocket_sessions_ended,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "WebSocket sessions closed."
    )

    histogram(:websocket_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Lifetime of a WebSocket session, from upgrade to close."
    )

    sum(:websocket_frames_received,
      measure: &__MODULE__.frames_received/1,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Frames received over WebSocket sessions, all frame types together."
    )

    sum(:websocket_frames_sent,
      measure: &__MODULE__.frames_sent/1,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Frames sent over WebSocket sessions, all frame types together."
    )

    sum(:websocket_received_bytes,
      measure: &__MODULE__.bytes_received/1,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Payload octets received over WebSocket sessions, excluding framing."
    )

    sum(:websocket_sent_bytes,
      measure: &__MODULE__.bytes_sent/1,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Payload octets sent over WebSocket sessions, excluding framing."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  @doc "The plug module serving a request, unwrapped from `{module, opts}`."
  @spec plug_module(map()) :: module() | String.t()
  def plug_module(metadata)

  def plug_module(%{plug: {module, _opts}}) when is_atom(module), do: module
  def plug_module(%{plug: module}) when is_atom(module) and module != nil, do: module
  def plug_module(_metadata), do: "unknown"

  @doc "Exception class of a failed request, bounded to the module or atom that names it."
  @spec exception_class(map()) :: atom() | String.t()
  def exception_class(metadata)

  def exception_class(%{exception: %module{}}), do: module
  def exception_class(%{exception: reason}) when is_atom(reason) and reason != nil, do: reason
  def exception_class(_metadata), do: "unknown"

  @doc "Whether a `:stop` event ended in an error rather than a response."
  @spec errored?(map()) :: boolean()
  def errored?(metadata), do: is_map_key(metadata, :error)

  # ---------------------------------------------------------------------------
  # Measurements
  # ---------------------------------------------------------------------------

  @doc """
  Wire size of a response, counted only when the response was compressed.

  `nil` for everything else, which the handler skips, so this counter and
  `uncompressed_response_bytes` cover exactly the same set of responses.
  """
  @spec compressed_body_bytes(map()) :: non_neg_integer() | nil
  def compressed_body_bytes(%{resp_uncompressed_body_bytes: _, resp_body_bytes: bytes}), do: bytes
  def compressed_body_bytes(_measurements), do: nil

  @doc "Total frames received in a WebSocket session, over all six frame types."
  @spec frames_received(map()) :: non_neg_integer()
  def frames_received(measurements), do: total(measurements, @recv_frame_counts)

  @doc "Total frames sent in a WebSocket session, over all six frame types."
  @spec frames_sent(map()) :: non_neg_integer()
  def frames_sent(measurements), do: total(measurements, @send_frame_counts)

  @doc "Total payload octets received in a WebSocket session."
  @spec bytes_received(map()) :: non_neg_integer()
  def bytes_received(measurements), do: total(measurements, @recv_frame_bytes)

  @doc "Total payload octets sent in a WebSocket session."
  @spec bytes_sent(map()) :: non_neg_integer()
  def bytes_sent(measurements), do: total(measurements, @send_frame_bytes)

  # Six map lookups once per closed session, against 24 series per websock
  # module if every frame measurement were exported on its own.
  defp total(measurements, keys) do
    Enum.reduce(keys, 0, fn key, acc ->
      case measurements do
        %{^key => value} when is_integer(value) -> acc + value
        _ -> acc
      end
    end)
  end
end
