defmodule Caliper.Integrations.Brod do
  @moduledoc """
  Producer metrics for [`brod`](https://hex.pm/packages/brod), the Erlang
  Kafka client, plus optional polling of client connection health.

      integration Caliper.Integrations.Brod, clients: [:my_kafka_client]

  ## brod emits exactly one event

  `[:brod, :produce_request_sent]`, added in brod 4.6.2, and that is the
  entire telemetry surface: no consumer events, no connection events, no
  group events, no span. `kafka_protocol` emits nothing at all.

  So this integration is one event family plus a poller, and several things
  you would expect to chart are simply not observable:

    * **Produce latency** — the event is not a span and carries no duration.
    * **Produce errors** — the event fires only on success. A failed send and
      a Kafka error code both emit nothing, so an error *rate* cannot be
      derived from telemetry here at all.
    * **Transactional writes** — those bypass `brod_producer`, so they are
      not counted.

  Attaching on brod < 4.6.2 is harmless: the handler simply never fires.

  ## `messages` counts wire sends, not messages produced

  The event fires after the bytes reach the socket and **before** any ack. A
  nacked batch is re-buffered and sent again, firing again, so summed `count`
  exceeds the number of distinct messages produced. The gap between the two
  *is* the retry rate, which is the useful reading — but it means
  `brod_messages_total` is "messages written to a socket", and this is why it
  is not named `messages_produced`.

  `required_acks: 0` still emits, since the event precedes the ack check.

  ## `bytes` is an estimate, by brod's own documentation

  `key + value + headers + 8` per message, measured **before encoding and
  compression**. It excludes protocol framing, magic bytes, attributes and
  length tags, and the `+8` timestamp allowance over-counts small messages
  whose wire varint is one byte. Useful as a trend and for relative topic
  comparison; not a wire-bytes figure, and it will not match broker-side
  byte metrics.

  ## Partition collapses by default

  `topic` is bounded by the application. `partition` multiplies every series
  by the partition count — fifty partitions is fifty series per metric per
  topic — and is rarely what you alert on.

  So by default the label is present but pinned to `"all"`, which is one
  dense slab cell. Set `partition_tag: true` when diagnosing a hot partition
  and it carries the real partition number.

  ## Polling is deliberately limited to free reads

  Give `:clients` the client ids to poll. Only `brod_client`'s own state is
  read, which is small and holds no message payloads, yielding per-broker
  connection health that brod exposes no API for.

  Everything else is deliberately not polled:

    * **Producer buffer depth** would need `:sys.get_state` on each producer,
      and that copies the whole buffer — including the queued message
      payloads. On a backed-up producer, the exact moment you most want the
      reading, that is megabytes copied per poll. Worse, a producer blocked
      on a slow broker does not answer system messages, so the poll would
      block too.
    * **Consumer lag** needs the broker's high-watermark, and every route to
      it is a Kafka request; most open a fresh TCP connection per call. That
      belongs on a slow, explicit schedule rather than hidden inside a
      metrics poller.
  """

  use Caliper.Integration, name: :brod, requires: :brod, prefix: [:kafka]

  @conn_states [:connected, :dead]

  option(:max_series, default: 500, doc: "Cardinality cap per metric.")

  option(:partition_tag,
    default: false,
    doc:
      "Report the real partition rather than collapsing it to \"all\". " <>
        "Multiplies series by the partition count."
  )

  option(:clients,
    default: [],
    doc: "brod client ids to poll for connection health. Empty disables polling."
  )

  option(:poll_rate, default: 15_000, doc: "Poll interval in milliseconds.")

  event [:brod, :produce_request_sent] do
    tag(:topic)
    tag(:partition, fun: partition_extractor(opts), values: partition_domain(opts))

    counter(:produce_requests,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Produce requests written to a socket. One request batches many produce calls."
    )

    # The batch factor is large and variable, so request count is not
    # throughput; this is.
    sum(:messages,
      measure: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages written to a socket. Retried batches are counted again."
    )

    sum(:produce_bytes,
      measure: :bytes,
      unit: :byte,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Estimated payload bytes, before encoding and compression. Not a wire-bytes figure."
    )
  end

  # An empty `:clients` list makes both measures return no series at all, so
  # polling costs one timer and nothing else when it is not configured.
  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:client_connections,
      measure: {__MODULE__, :client_connections, [Keyword.fetch!(opts, :clients)]},
      tags: [:client, :state],
      doc: "Payload connections per brod client, by state. dead means a recorded failure."
    )

    gauge(:client_up,
      measure: {__MODULE__, :client_up, [Keyword.fetch!(opts, :clients)]},
      tags: [:client],
      doc: "1 when the brod client process is alive, 0 otherwise."
    )
  end

  # ---------------------------------------------------------------------------
  # Tags
  # ---------------------------------------------------------------------------

  # Every metric in an event block carries that block's tags, so a tag cannot
  # be declared and then left off one metric. Turning `partition` off
  # therefore collapses it to a single value rather than removing it: the
  # label stays in the exposition, and the series count does not move.
  defp partition_extractor(opts) do
    if Keyword.fetch!(opts, :partition_tag) do
      &__MODULE__.partition/1
    else
      fn _metadata -> "all" end
    end
  end

  # A one-value domain is dense and costs a single slab cell.
  defp partition_domain(opts) do
    if Keyword.fetch!(opts, :partition_tag), do: :dynamic, else: ["all"]
  end

  @doc "Partition as a string, since a tag value is a label."
  @spec partition(map()) :: String.t()
  def partition(metadata)

  def partition(%{partition: p}) when is_integer(p), do: Integer.to_string(p)
  def partition(_metadata), do: "unknown"

  # ---------------------------------------------------------------------------
  # Polling
  # ---------------------------------------------------------------------------

  @doc """
  Payload connections per client, split into live and dead.

  brod records a failed broker connection in place, as
  `{:dead_since, timestamp, reason}` where the pid would be, and exposes no
  API for it — `:sys.get_state/1` on the client is the only route. The client
  state is small and holds no message payloads, so this is cheap.

  The failure reason is deliberately not a label: it is an arbitrary term.
  """
  @spec client_connections([atom()]) :: [{keyword(), non_neg_integer()}]
  def client_connections(clients) do
    Enum.flat_map(clients, fn client ->
      counts = connection_counts(client)
      for state <- @conn_states, do: {[client: to_string(client), state: state], counts[state]}
    end)
  end

  @doc "1 when a brod client is registered and alive, 0 otherwise."
  @spec client_up([atom()]) :: [{keyword(), 0 | 1}]
  def client_up(clients) do
    for client <- clients do
      {[client: to_string(client)], if(alive?(client), do: 1, else: 0)}
    end
  end

  defp connection_counts(client) do
    case payload_conns(client) do
      conns when is_list(conns) ->
        Enum.reduce(conns, %{connected: 0, dead: 0}, fn conn, acc ->
          Map.update!(acc, conn_state(conn), &(&1 + 1))
        end)

      _ ->
        %{connected: 0, dead: 0}
    end
  end

  # `#state{}` field 5 is `payload_conns`, a list of `#conn{}` whose field 3
  # is either a live pid or `{:dead_since, _, _}`. Positional because brod
  # keeps these records in `.erl` files rather than a public header, so
  # `Record.extract/2` cannot reach them.
  #
  # A short timeout rather than the default: a client wedged on a broker is
  # exactly when this is called, and a metrics poll must not inherit that
  # wait.
  defp payload_conns(client) do
    if alive?(client) do
      case :sys.get_state(client, 1_000) do
        state when is_tuple(state) and tuple_size(state) >= 5 -> elem(state, 4)
        _ -> []
      end
    else
      []
    end
  catch
    # A timeout or a dying client is a reading of zero, not a crashed poller.
    :exit, _ -> []
  end

  defp conn_state(conn) when is_tuple(conn) and tuple_size(conn) >= 3 do
    case elem(conn, 2) do
      pid when is_pid(pid) -> :connected
      _ -> :dead
    end
  end

  defp conn_state(_conn), do: :dead

  defp alive?(client) when is_atom(client) do
    case Process.whereis(client) do
      nil -> false
      pid -> Process.alive?(pid)
    end
  end

  defp alive?(_client), do: false
end
