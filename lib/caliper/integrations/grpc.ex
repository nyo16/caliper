defmodule Caliper.Integrations.GRPC do
  @moduledoc """
  Client-side metrics for [`grpc`](https://hex.pm/packages/grpc): RPC rate,
  latency and status, plus the connection and DNS layers underneath.

      integration Caliper.Integrations.GRPC

  Telemetry is automatic. `GRPC.Stub.call/6` wraps the interceptor chain in a
  span itself, so nothing has to be registered — unlike
  `GRPC.Client.Interceptors.Logger`, which emits no telemetry at all and only
  logs.

  ## Client only, deliberately

  `grpc` 1.2 is split: `grpc_core` holds the types and the telemetry
  *documentation*, `grpc` holds the client. `grpc_core` documents five
  `[:grpc, :server, :rpc, *]` events and provides `GRPC.Telemetry.server_span/5`
  to emit them — but nothing in either package calls it, because the server
  lives in a package that is not a dependency of the client.

  Attaching to events that cannot fire would add handler lookups and a row of
  permanently-zero panels, so this integration attaches to the client only.

  There is a second, dead client emitter for the same reason:
  `GRPC.Telemetry.client_span/3` in `grpc_core` publishes the same
  `[:grpc, :client, :rpc, *]` names with a *different* measurement set and
  without `:result`. `GRPC.Stub` wires up `GRPC.Client.Telemetry` instead. The
  tag extractors here read defensively so that a third party calling the
  legacy one cannot crash a handler.

  ## Streaming RPCs stop at setup, not at completion

  `GRPC.Stub.call/6` wraps every RPC kind in the same span, but a streaming
  call returns a `%GRPC.Client.Stream{}` immediately. Its `:stop` therefore
  measures *stream establishment*, not the stream's life, and its `result` is
  a bare struct matching neither `{:ok, _}` nor `{:error, _}`.

  So `rpc_duration` is tagged by `grpc_type`, and an unfiltered quantile over
  it mixes a full unary round trip with the time to allocate a stream. Filter
  to `grpc_type="unary"` for latency that means what it looks like. The
  `status` tag reports `"stream"` for those calls rather than inventing a
  success.

  There are **no per-message events** anywhere in the library, so stream
  throughput is not derivable; the closest signals are the `transport_streams`
  gauge and `transport_connection_closures`.

  ## Status is an integer that has to be dug out

  `%GRPC.RPCError{}.status` is always an integer in 0..16 — `parse_args/2`
  normalizes atoms at construction — and it is not a top-level metadata key.
  It lives inside `result`, or inside `reason` on `:exception`, since a
  request-streaming failure raises rather than returns.

  `GRPC.Status.code_name/1` has no fallback clause and raises on anything
  outside 0..16, so the mapping here is a local table that folds the
  unexpected into `"unknown"`.

  ## Failure attribution is free, and absent on success

  The adapters record *why* a call failed through the process dictionary, and
  the span lifts it into `failure_stage` and `failure_reason` — both absent
  entirely when the call succeeded, which is what the `status` tag keys off.
  This is attribution no amount of error-string parsing would recover:
  `local_pre_send` means the request never left, `remote` means the server
  answered with an error.

  ## Connection failures are counted twice over, on purpose

  Two layers report the same incident differently, and both are worth having:

    * `[:grpc, :client, :transport, :connect_error]` is emitted **only** when
      the adapter can attribute a stage (`resolve`, `tcp`, `tls`, `http2`);
      anything it cannot classify is dropped. It therefore **under-reports**
      and is a breakdown, not a count.
    * `[:grpc, :client, :connection, :connect_error]` is the supervised
      connection's own retry loop and does not drop anything. That is the
      count to alert on.

  One further asymmetry: on the Mint adapter a failed connect emits
  `:stopped` twice (once from `connect_failed/2`, once from `terminate/2`),
  where Gun guards against it. `transport_connection_closures` is inflated on
  Mint for failed connects; use the connection-level metrics for truth.

  ## What is deliberately not a label

  `logical_connection_ref`, `transport_ref`, `name` and
  `telemetry_span_context` are references and pids — the library's own docs
  say they are correlation values and not labels, and `name` is a reference
  despite its name, so it would change on every restart. `request` is the
  caller's protobuf struct and `headers` can carry credentials.

  `service` and `method` come from the compiled protos, so they are bounded by
  the code rather than by traffic.
  """

  use Caliper.Integration, name: :grpc, requires: GRPC.Stub, prefix: [:grpc]

  @compile {:no_warn_undefined,
            [GRPC.Client.Stream, GRPC.Client.Adapters.Gun, GRPC.Client.Adapters.Mint]}

  @unknown "unknown"

  # The 17 canonical gRPC status codes. A local table because `GRPC.Status`
  # offers no integer -> atom direction and raises outside 0..16.
  @status_names %{
    0 => "ok",
    1 => "cancelled",
    2 => "unknown",
    3 => "invalid_argument",
    4 => "deadline_exceeded",
    5 => "not_found",
    6 => "already_exists",
    7 => "permission_denied",
    8 => "resource_exhausted",
    9 => "failed_precondition",
    10 => "aborted",
    11 => "out_of_range",
    12 => "unimplemented",
    13 => "internal",
    14 => "unavailable",
    15 => "data_loss",
    16 => "unauthenticated"
  }

  # Plus the two outcomes that are not a status code: a streaming call, which
  # has none yet, and anything unrecognised.
  @statuses Map.values(@status_names) ++ ["stream", @unknown]

  @grpc_types [:unary, :client_stream, :server_stream, :bidirectional_stream]
  @failure_stages [:local_pre_send, :after_dispatch, :remote, :none]
  @failure_reasons [:connection_unavailable, :stream_error, :deadline, :none]
  @connect_stages [:resolve, :tcp, :tls, :http2]
  @await_results [:ok, :disconnected, :abandoned]
  @adapters ["gun", "mint", @unknown]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")

  event [:grpc, :client, :rpc, :stop] do
    tag(:service, fun: &__MODULE__.service/1)
    tag(:method, fun: &__MODULE__.method/1)
    tag(:grpc_type, fun: &__MODULE__.grpc_type/1, values: @grpc_types)
    tag(:status, fun: &__MODULE__.status/1, values: @statuses)
    tag(:failure_stage, fun: &__MODULE__.failure_stage/1, values: @failure_stages)

    counter(:rpcs,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Client RPCs that completed. For streaming calls this is stream setup, not the stream."
    )

    histogram(:rpc_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Client RPC round trip. Filter to grpc_type=\"unary\"; streaming calls measure setup only."
    )
  end

  event [:grpc, :client, :rpc, :exception] do
    tag(:service, fun: &__MODULE__.service/1)
    tag(:method, fun: &__MODULE__.method/1)
    tag(:grpc_type, fun: &__MODULE__.grpc_type/1, values: @grpc_types)
    tag(:kind, values: [:error, :exit, :throw])
    tag(:failure_reason, fun: &__MODULE__.failure_reason/1, values: @failure_reasons)

    counter(:rpc_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Client RPCs that raised. A request-streaming failure raises rather than returning."
    )
  end

  # --- transport (per TCP/TLS connection, one per adapter process) -----------

  event [:grpc, :client, :transport, :connected] do
    tag(:adapter, fun: &__MODULE__.adapter/1, values: @adapters)
    tag(:reconnect, values: [true, false])

    counter(:transport_connections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Transport connections established. reconnect=\"true\" is the reconnect-storm signal."
    )
  end

  event [:grpc, :client, :transport, :connect_error] do
    tag(:adapter, fun: &__MODULE__.adapter/1, values: @adapters)
    tag(:stage, values: @connect_stages)

    counter(:transport_connect_errors,
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Connect failures the adapter could attribute to a stage. Under-reports: " <>
          "unclassifiable failures are not emitted. Alert on connection_connect_errors instead."
    )
  end

  event [:grpc, :client, :transport, :stopped] do
    tag(:adapter, fun: &__MODULE__.adapter/1, values: @adapters)

    counter(:transport_connection_closures,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Transport connections that closed. Inflated on Mint for failed connects."
    )

    sum(:transport_streams_terminated,
      measure: :streams_terminated,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "In-flight streams killed by a connection closing."
    )
  end

  event [:grpc, :client, :transport, :down] do
    tag(:adapter, fun: &__MODULE__.adapter/1, values: @adapters)

    counter(:transport_connection_downs,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Established transport connections that dropped."
    )
  end

  event [:grpc, :client, :transport, :streams] do
    tag(:adapter, fun: &__MODULE__.adapter/1, values: @adapters)

    gauge(:transport_streams,
      measure: :active,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "HTTP/2 streams currently open on a connection."
    )
  end

  # --- supervised connection (the retry loop above the transport) ------------

  event [:grpc, :client, :connection, :connected] do
    counter(:connections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Supervised connections established, including after a retry or supervisor restart."
    )

    # `retry_attempt` is a measurement here and metadata on `:connect_error`:
    # same name, different compartment.
    sum(:connection_retries,
      measure: :retry_attempt,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Failed attempts preceding a successful connect. Non-zero means this was a recovery."
    )
  end

  event [:grpc, :client, :connection, :connect_error] do
    counter(:connection_connect_errors,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Connect attempts that failed. Unlike the transport event, this drops nothing."
    )

    histogram(:connection_retry_delay,
      measure: :retry_delay,
      unit: :millisecond,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Backoff before the next attempt. Already milliseconds, not native units."
    )
  end

  event [:grpc, :client, :connection, :disconnected] do
    counter(:connection_disconnections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Supervised connections that went down."
    )
  end

  event [:grpc, :client, :connection, :await_ready, :stop] do
    tag(:result, values: @await_results)

    histogram(:connection_await_ready,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time a caller waited for a connection to become ready."
    )
  end

  # --- DNS -------------------------------------------------------------------

  # `:stop` and `:error` are mutually exclusive leaves, not a span pair: there
  # is no `[:grpc, :client, :resolve, :start]`.
  event [:grpc, :client, :resolve, :stop] do
    histogram(:resolve_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "DNS resolution time for a target."
    )

    # `address_count` is a measurement-shaped value that lives in metadata, so
    # it needs a reader rather than a measurement key.
    sum(:resolved_addresses,
      measure: &__MODULE__.address_count/2,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Addresses returned by DNS. Zero over a window means an empty result, not an error."
    )
  end

  event [:grpc, :client, :resolve, :error] do
    counter(:resolve_errors,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "DNS resolutions that failed."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  @doc "Service name from the call's stream, e.g. `\"helloworld.Greeter\"`."
  @spec service(map()) :: String.t()
  def service(metadata)

  def service(%{stream: %{service_name: name}}) when is_binary(name), do: name
  def service(_metadata), do: @unknown

  @doc "Method name from the call's stream."
  @spec method(map()) :: String.t()
  def method(metadata)

  def method(%{stream: %{method_name: name}}) when is_binary(name), do: name
  def method(_metadata), do: @unknown

  @doc "One of the four gRPC call shapes."
  @spec grpc_type(map()) :: atom()
  def grpc_type(metadata)

  def grpc_type(%{stream: %{grpc_type: type}}) when type in @grpc_types, do: type
  def grpc_type(_metadata), do: :unary

  @doc """
  The gRPC status as a name.

  Dug out of `result`, since there is no top-level status key, and folded to
  `"unknown"` rather than raising the way `GRPC.Status.code_name/1` would.
  A streaming call reports `"stream"`: it has no status yet.
  """
  @spec status(map()) :: String.t()
  def status(metadata)

  def status(%{result: {:ok, _}}), do: "ok"

  def status(%{result: {:error, %{status: code}}}) when is_integer(code),
    do: Map.get(@status_names, code, @unknown)

  # A request-streaming failure raises, so the error can arrive as `reason`.
  def status(%{reason: %{status: code}}) when is_integer(code),
    do: Map.get(@status_names, code, @unknown)

  # Streaming setup returns the stream itself, which is neither ok nor error.
  # Matched structurally rather than with `%GRPC.Client.Stream{}`, which would
  # make this module uncompilable wherever `grpc` is absent.
  def status(%{result: %{__struct__: GRPC.Client.Stream}}), do: "stream"

  # A failure the adapter marked but that produced no status code.
  def status(%{failure_stage: stage}) when not is_nil(stage), do: @unknown

  # The legacy `grpc_core` emitter publishes `:stop` with no `:result` at all.
  def status(_metadata), do: @unknown

  @doc """
  Where a failed call died, or `:none` when it did not fail.

  The key is absent on success, which is the success check itself.
  """
  @spec failure_stage(map()) :: atom()
  def failure_stage(metadata)

  def failure_stage(%{failure_stage: stage}) when stage in @failure_stages, do: stage
  def failure_stage(_metadata), do: :none

  @doc "Why a failed call died, or `:none`."
  @spec failure_reason(map()) :: atom()
  def failure_reason(metadata)

  def failure_reason(%{failure_reason: reason}) when reason in @failure_reasons, do: reason
  def failure_reason(_metadata), do: :none

  @doc "Which HTTP/2 adapter a connection event came from."
  @spec adapter(map()) :: String.t()
  def adapter(metadata)

  def adapter(%{adapter: GRPC.Client.Adapters.Gun}), do: "gun"
  def adapter(%{adapter: GRPC.Client.Adapters.Mint}), do: "mint"
  def adapter(_metadata), do: @unknown

  @doc "Addresses a DNS resolution returned, read from metadata rather than measurements."
  @spec address_count(map(), map()) :: non_neg_integer()
  def address_count(measurements, metadata)

  def address_count(_measurements, %{address_count: count}) when is_integer(count) and count >= 0,
    do: count

  def address_count(_measurements, _metadata), do: 0
end
