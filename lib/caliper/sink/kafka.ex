defmodule Caliper.Sink.Kafka do
  @moduledoc """
  Produces metrics to a Kafka topic as OTLP protobuf, via
  [`brod`](https://hex.pm/packages/brod).

      sink Caliper.Sink.Kafka,
        endpoints: [{"localhost", 9092}],
        topic: "otlp_metrics",
        export_interval: 10_000

  ## Why a queue instead of the collector

  `Caliper.Sink.OTLP` needs the collector reachable at export time. A broker
  decouples that: producers write, the collector's `kafka` receiver reads, and
  a collector restart costs consumer lag rather than data. It is also the
  usual way to fan one metric stream out to several consumers — a collector,
  a stream processor, an archival job — without the application knowing about
  any of them.

  The cost is a broker to run and retention to size, so this is worth it when
  one is already there.

  ## Encoding

  By default the bytes on the topic are exactly what `Caliper.Sink.OTLP`
  would POST: an `ExportMetricsServiceRequest`. The OpenTelemetry Collector's
  `kafka` receiver reads it as-is:

      receivers:
        kafka:
          brokers: [localhost:9092]
          topic: otlp_metrics
          encoding: otlp_proto

  `encoding:` picks between three:

    * `:otlp_proto` (default) — compact, and what a collector expects.
    * `:otlp_json` — the same structure in the protobuf JSON mapping, read by
      the collector as `encoding: otlp_json`. Roughly four times the bytes;
      worth it when something other than a collector has to read the topic.
    * `:avro` — one flat row per data point under a single schema
      (`Caliper.Avro.Schema`). **A collector cannot read this** — its Kafka
      receiver does not decode Avro metrics — so choose it when the consumer
      is a stream processor, a warehouse or a lake.

  ### Avro framing

  Avro datums carry no schema, so `:avro_framing` says where the reader gets
  one:

    * `:ocf` (default) — an Object Container File header per message. Self
      describing, so any Avro reader opens it with nothing configured, at
      roughly 1.5 KB of header per message.
    * `:confluent` — a zero byte and a four-byte schema id, with
      `:avro_schema_id` saying which. Five bytes, and the usual choice when a
      Schema Registry is in play. Register `Caliper.Avro.Schema.json/0`
      under that id first.
    * `:raw` — datums only.

  ## Message size

  Kafka's default `max.message.bytes` is 1 MiB, and a reporter with many
  series will exceed it. An export that would is split into several messages,
  each a complete, independently decodable OTLP request, sized by
  `:max_message_bytes`. Raise it to match a broker configured larger.

  Splitting interacts with `temporality: :delta`: the checkpoint covers the
  whole snapshot, so if a later message fails, the earlier ones are produced
  again in the next window and those deltas are counted twice. This sink
  therefore defaults to `:cumulative`, where a resent reading is the same
  reading. Use `:delta` only if the consumer deduplicates.

  ## Ordering and partitioning

  Metric points carry their own timestamps, so ordering across partitions does
  not affect correctness. The default partitioner is `:random`, which spreads
  load. Pass `partition: :hash` with a stable `:key` — the node name, by
  default — to keep one node's exports on one partition, which a stateful
  consumer may want.

  ## Options

    * `:endpoints` — `[{host, port}]`, required unless `:client` names an
      already-started `brod` client. Accepts `"host:port"` strings too.
    * `:topic` — default `"otlp_metrics"`. Must exist, or the broker must
      allow auto-creation.
    * `:client` — `brod` client id, default `:caliper_kafka`. If a client by
      that name is already running it is reused and `:endpoints` is ignored,
      which is how to share an application's existing client.
    * `:client_config` — passed to `:brod.start_client/3`, for SSL and SASL.
    * `:producer_config` — passed to `:brod.start_producer/3`. Set
      `required_acks` and `compression` here.
    * `:partition` — `:random` (default), `:hash`, a partition number, or a
      `brod` partitioner function.
    * `:key` — message key, default the node name. Only meaningful with
      `partition: :hash`.
    * `:resource` — resource attributes merged over the reporter's, so two
      push sinks produce distinguishable series. Without it a transport that
      stops delivering is invisible.
    * `:encoding` — `:otlp_proto` (default), `:otlp_json` or `:avro`.
    * `:avro_framing` — `:ocf` (default), `:confluent` or `:raw`.
    * `:avro_schema_id` — schema id for `:confluent` framing, default 0.
    * `:max_message_bytes` — default 1_000_000, just under Kafka's 1 MiB.
    * `:export_interval` — milliseconds, default 10_000.
    * `:temporality` — `:cumulative` (default) or `:delta`.
    * `:histograms` — `:exponential` (default) or `:explicit`.
  """

  @behaviour Caliper.Sink

  alias Caliper.Sink.Push

  @impl Caliper.Sink
  def name, do: :kafka

  @impl Caliper.Sink
  def capabilities,
    do: [:counter, :sum, :gauge, :histogram, :exponential_histogram, :delta, :cumulative]

  @impl Caliper.Sink
  def child_spec(reporter, opts), do: child_spec(Keyword.put(opts, :reporter, reporter))

  @doc """
  Child spec for supervising this sink directly, with `:reporter` in `opts`.
  """
  def child_spec(opts) do
    opts
    |> Keyword.merge(sink: :kafka, suffix: Kafka, label: "Kafka", transport: __MODULE__.Transport)
    |> Push.child_spec()
  end

  @doc "Exports immediately. Useful in tests and on shutdown."
  def flush(reporter), do: Push.flush(reporter, Kafka)

  defmodule Transport do
    @moduledoc false
    # Produces an OTLP request to a Kafka topic with `brod`.

    @behaviour Caliper.Sink.Transport

    # `brod` is optional, so it is absent from a build that does not use this
    # sink. The calls below are reached only after `ensure_brod/0` confirms
    # the application started.
    @compile {:no_warn_undefined, :brod}

    @default_client :caliper_kafka
    @default_topic "otlp_metrics"

    @impl true
    def init(opts) do
      client = Keyword.get(opts, :client, @default_client)
      topic = Keyword.get(opts, :topic, @default_topic)

      with :ok <- ensure_brod(),
           {:ok, owns_client?} <- ensure_client(client, opts) do
        {:ok,
         %{
           client: client,
           topic: topic,
           owns_client?: owns_client?,
           partition: Keyword.get(opts, :partition, :random),
           key: Keyword.get(opts, :key, to_string(node())),
           max_bytes: Keyword.get(opts, :max_message_bytes, 1_000_000)
         }}
      end
    end

    @impl true
    def target(%{client: client, topic: topic}), do: "#{inspect(client)}/#{topic}"

    @impl true
    def max_payload_bytes(%{max_bytes: max}), do: max

    @impl true
    def send(payload, state) do
      case :brod.produce_sync(state.client, state.topic, state.partition, state.key, payload) do
        :ok ->
          :ok

        {:error, reason} ->
          # `brod` reports a down broker as a bare atom and a rejected produce
          # as a tagged tuple carrying the error code. Both are stable across
          # attempts, so either works as a fault signature unchanged.
          {:error, {:produce, reason}, "#{target(state)} produce failed: #{inspect(reason)}"}
      end
    catch
      # A producer that is restarting exits the caller rather than returning.
      # That is a transient broker fault like any other, not a reason to take
      # the sink's export loop down with it.
      :exit, reason ->
        {:error, {:exit, class(reason)},
         "#{target(state)} producer unavailable: #{inspect(reason)}"}
    end

    # `brod_sup` restarts a client on a delay, but it gives up permanently
    # after enough failures. Once that happens the client id names nothing,
    # and every later produce fails the same way — so the state is discarded
    # and `init/1` runs again, which starts a fresh client.
    @impl true
    def stale?({:produce, :client_down}, _state), do: true
    def stale?({:exit, :noproc}, _state), do: true
    def stale?(_signature, _state), do: false

    # Only a client this sink started is torn down; one that was already
    # running belongs to the application and outlives the sink.
    @impl true
    def close(%{owns_client?: true, client: client}) do
      :brod.stop_client(client)
      :ok
    end

    def close(_state), do: :ok

    defp class(reason) when is_tuple(reason) and tuple_size(reason) > 0, do: elem(reason, 0)
    defp class(reason), do: reason

    defp ensure_brod do
      case Application.ensure_all_started(:brod) do
        {:ok, _} ->
          :ok

        {:error, reason} ->
          {:error,
           "Caliper.Sink.Kafka needs the :brod application. " <>
             "Add {:brod, \"~> 4.0\"} to your deps (#{inspect(reason)})."}
      end
    end

    defp ensure_client(client, opts) do
      case :brod.start_client(endpoints(opts), client, client_config(opts)) do
        :ok ->
          {:ok, true}

        # Already running: reuse it rather than fight over the name. This is
        # the documented way to share an application's own `brod` client.
        {:error, {:already_started, _pid}} ->
          {:ok, false}

        {:error, reason} ->
          {:error, "Caliper.Sink.Kafka could not start client: #{inspect(reason)}"}
      end
    end

    # `auto_start_producers` lets `brod` create the topic's producer on the
    # first send instead of requiring one up front.
    #
    # Calling `start_producer/3` eagerly fails when no broker is reachable,
    # and retrying it on every export accumulates restarts inside `brod_sup`
    # until brod's own supervisor gives up — so a metrics sink would end up
    # taking down the Kafka client the application might also be using. Let
    # brod own reconnection, which it already does well, and treat a send
    # failure as the transient thing it is.
    defp client_config(opts) do
      opts
      |> Keyword.get(:client_config, [])
      |> Keyword.put_new(:auto_start_producers, true)
      |> Keyword.put_new(:default_producer_config, Keyword.get(opts, :producer_config, []))
    end

    # `brod` wants `[{charlist, integer}]`; accept the shapes people actually
    # write a broker list in.
    defp endpoints(opts) do
      opts
      |> Keyword.get(:endpoints, [{"localhost", 9092}])
      |> List.wrap()
      |> Enum.map(&endpoint/1)
    end

    defp endpoint({host, port}) when is_binary(host), do: {String.to_charlist(host), port}
    defp endpoint({host, port}), do: {host, port}

    defp endpoint(binary) when is_binary(binary) do
      case String.split(binary, ":", parts: 2) do
        [host, port] -> {String.to_charlist(host), String.to_integer(port)}
        [host] -> {String.to_charlist(host), 9092}
      end
    end
  end
end
