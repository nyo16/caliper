defmodule Caliper.Sink.Transport do
  @moduledoc """
  How a push sink gets an encoded payload to somewhere else.

  Every push sink shares one export loop (`Caliper.Sink.Push`): take a
  snapshot, encode it as OTLP, hand the bytes to a transport, and advance the
  delta checkpoint only if the transport accepted them. The parts that are
  easy to get subtly wrong — the checkpoint rule, fault collapsing, payload
  chunking — live there once, so a transport is only the last step.

  A transport is a plain module, not a process. It is called from the sink's
  own `GenServer`, so a blocking send blocks only that sink's export loop.
  """

  @typedoc "Whatever the transport needs to send: a connection, a topic, a URL."
  @type state :: term()

  @typedoc """
  A value that identifies *what kind* of failure this is, used to collapse a
  run of identical failures into one log line.

  It must exclude anything that varies between attempts — a timestamp, a
  request id, a resolved address — or every failure looks new and the
  collapsing does nothing.
  """
  @type signature :: term()

  @doc "Builds the transport state. Raises or returns `{:error, reason}` if it cannot."
  @callback init(opts :: keyword()) :: {:ok, state()} | {:error, term()}

  @doc """
  Sends one encoded payload.

  `{:error, signature, message}` on failure: `message` is logged verbatim, and
  `signature` decides whether this is the same fault as the previous one.

  A payload is bytes, except for encodings whose payload has a destination
  the transport cannot infer from its own configuration. The ClickHouse
  encoding is the one: a single export writes gauges, sums and two shapes of
  histogram to four different tables, so its payload arrives as
  `{table_kind, bytes}` and the transport turns the kind into one `INSERT`.
  """
  @callback send(payload :: binary() | {term(), binary()}, state()) ::
              :ok | {:error, signature(), message :: String.t()}

  @doc "Where this transport points, for log lines: a URL, a broker list, a topic."
  @callback target(state()) :: String.t()

  @doc """
  The largest payload this transport will accept, or `:infinity`.

  `Caliper.Sink.Push` splits an export that would exceed it into several
  payloads, each a self-contained OTLP request. Kafka defaults to 1 MiB per
  message and Pub/Sub caps a request at 10 MiB, so for those this is a real
  limit rather than a formality.
  """
  @callback max_payload_bytes(state()) :: pos_integer() | :infinity

  @doc "Releases anything `init/1` acquired."
  @callback close(state()) :: :ok

  @doc """
  Whether a failure means the transport state is no longer usable.

  Most failures are transient and the same state works again on the next
  tick. A few mean the thing `init/1` built is gone for good — a `brod`
  client whose supervisor gave up, for instance — and retrying against it
  would fail forever. Returning `true` makes `Caliper.Sink.Push` discard the
  state and run `init/1` again.

  Defaults to `false`, which is the safe answer: a transport that never
  reconnects is a bug, but one that reconnects on every blip is a reconnect
  storm.
  """
  @callback stale?(signature(), state()) :: boolean()

  @optional_callbacks close: 1, max_payload_bytes: 1, stale?: 2
end
