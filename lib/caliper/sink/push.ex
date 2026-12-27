defmodule Caliper.Sink.Push do
  @moduledoc """
  The export loop every push sink runs.

  One `GenServer` per sink per reporter: wake on an interval, take a snapshot,
  encode it as OTLP, hand the bytes to a `Caliper.Sink.Transport`, and advance
  the delta checkpoint only if the transport accepted them.

  Sinks differ in where bytes go, not in any of that, so HTTP, Kafka and
  Pub/Sub share this module rather than three copies of the checkpoint rule.
  Copies were the real risk: the rule is one line and getting it backwards
  silently loses every increment recorded during an outage.
  """

  use GenServer

  require Logger

  alias Caliper.Avro
  alias Caliper.ClickHouse
  alias Caliper.OTLP.Encode
  alias Caliper.OTLP.Json
  alias Caliper.OTLP.Proto
  alias Caliper.Snapshot

  @encodings [:otlp_proto, :otlp_json, :avro, :clickhouse]

  @doc false
  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :reporter), Keyword.fetch!(opts, :sink)},
      start: {__MODULE__, :start_link, [opts]}
    }
  end

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: process_name(opts))
  end

  @doc "Exports immediately. Useful in tests and on shutdown."
  def flush(reporter, suffix), do: GenServer.call(name(reporter, suffix), :flush, 30_000)

  # One atom per reporter per sink, at boot, from module names already in the
  # supervision tree. `safe_concat/2` would raise on first boot.
  # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
  defp name(reporter, suffix), do: Module.concat(reporter, suffix)

  defp process_name(opts),
    do: name(Keyword.fetch!(opts, :reporter), Keyword.fetch!(opts, :suffix))

  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    state = %{
      reporter: Keyword.fetch!(opts, :reporter),
      sink: Keyword.fetch!(opts, :sink),
      label: Keyword.fetch!(opts, :label),
      transport: Keyword.fetch!(opts, :transport),
      transport_opts: opts,
      transport_state: nil,
      interval: Keyword.get(opts, :export_interval, 10_000),
      temporality: Keyword.get(opts, :temporality, :cumulative),
      histograms: Keyword.get(opts, :histograms, :exponential),
      # Checked here rather than at the first export: an unknown encoding is a
      # typo in configuration, not a transient failure, and it should stop the
      # reporter at boot where someone will see it.
      encoding: encoding(opts),
      avro_framing: Keyword.get(opts, :avro_framing, :ocf),
      avro_schema_id: Keyword.get(opts, :avro_schema_id, 0),
      # Merged over the reporter's resource. Two push sinks otherwise send
      # byte-identical series, so a collector receiving both cannot tell them
      # apart — and a transport that silently stops delivering looks exactly
      # like one that is working, because the other is still filling the same
      # series.
      resource: Map.new(Keyword.get(opts, :resource, %{})),
      # How long the final export on shutdown may take. `0` skips it.
      shutdown_timeout: Keyword.get(opts, :shutdown_timeout, 5_000),
      scope: {"caliper", Application.spec(:caliper, :vsn) |> to_string()},
      prev: %{},
      window_start: System.system_time(:nanosecond),
      fault: nil
    }

    # The transport is connected lazily, and a failure to connect leaves the
    # sink running rather than stopping it.
    #
    # A broker or collector that is not up yet is the normal case — during a
    # deploy, in a test run, on a laptop without the docker stack — and it is
    # transient. Stopping here would take the reporter's supervisor down with
    # it and, through `rest_for_one`, the application behind it: an
    # unreachable *metrics* backend would become an outage. Instead the sink
    # retries on each tick and reports through the same fault collapsing as
    # any other failure.
    state = connect(state)

    schedule(state)
    {:ok, state}
  end

  # Only ever called with no transport state: once from `init/1`, and from
  # `export/1`'s disconnected clause.
  defp connect(%{transport_state: nil} = state) do
    case state.transport.init(state.transport_opts) do
      {:ok, transport_state} ->
        %{state | transport_state: transport_state}

      {:error, reason} ->
        report({:error, {:connect, class(reason)}, describe(reason)}, state)
    end
  end

  # A transport reports a configuration problem as a string and a connection
  # problem as a term; both have to collapse to something stable.
  defp class(reason) when is_binary(reason), do: :config
  defp class(reason) when is_atom(reason), do: reason
  defp class(reason) when is_tuple(reason) and tuple_size(reason) > 0, do: elem(reason, 0)
  defp class(_reason), do: :unknown

  defp describe(reason) when is_binary(reason), do: reason
  defp describe(reason), do: "could not connect: #{inspect(reason)}"

  @impl true
  def handle_info(:export, state) do
    state = export(state)
    schedule(state)
    {:noreply, state}
  end

  @impl true
  def handle_call(:flush, _from, state) do
    state = export(state)
    {:reply, :ok, state}
  end

  @impl true
  def terminate(_reason, %{transport_state: nil}), do: :ok

  # The final export runs in a separate process under a deadline.
  #
  # A supervisor gives a child a bounded time to stop and then kills it; an
  # export to a hung broker can exceed that, which turns an orderly shutdown
  # into a brutal kill of the whole subtree. Running it here inline would make
  # the sink the slowest thing in the tree exactly when something is already
  # wrong.
  def terminate(_reason, state) do
    flush_within(state, state.shutdown_timeout)

    if function_exported?(state.transport, :close, 1) do
      state.transport.close(state.transport_state)
    end

    :ok
  end

  defp flush_within(_state, 0), do: :ok

  defp flush_within(state, timeout) do
    {pid, ref} = spawn_monitor(fn -> export(state) end)

    receive do
      {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
    after
      timeout ->
        Process.demonitor(ref, [:flush])
        Process.exit(pid, :kill)
        :ok
    end
  end

  defp schedule(%{interval: interval}), do: Process.send_after(self(), :export, interval)

  # ---------------------------------------------------------------------------
  # Export
  # ---------------------------------------------------------------------------

  defp export(%{transport_state: nil} = state) do
    case connect(state) do
      # Still down. The snapshot is not taken and the checkpoint does not
      # move, so nothing is lost by waiting for the next tick.
      %{transport_state: nil} = state -> state
      state -> export(state)
    end
  end

  defp export(state) do
    snapshot =
      state.reporter
      |> Snapshot.take(sink: state.sink)
      |> put_resource(state.resource)

    {metrics, prev} = encode(snapshot, state)

    case metrics do
      [] ->
        commit(state, prev, snapshot.time_unix_nano)

      metrics ->
        result =
          metrics
          |> chunk(budget(snapshot.resource, state))
          |> send_all(snapshot.resource, state)

        state = result |> report(state) |> discard_if_stale(result)

        case result do
          :ok -> commit(state, prev, snapshot.time_unix_nano)
          {:error, _, _} -> state
        end
    end
  end

  # A transport whose state is dead stays dead: every later send fails the
  # same way. Dropping it makes the next tick run `init/1` again. Transports
  # that do not implement `stale?/2` keep their state, which is the right
  # default for the ones whose state is only configuration.
  defp discard_if_stale(state, :ok), do: state

  defp discard_if_stale(state, {:error, signature, _message}) do
    if function_exported?(state.transport, :stale?, 2) and
         state.transport.stale?(signature, state.transport_state) do
      %{state | transport_state: nil}
    else
      state
    end
  end

  # All-or-nothing: the checkpoint covers the whole snapshot, so one failed
  # chunk has to retain it for every chunk. Under `:cumulative` that is free,
  # because a resent reading is the same reading. Under `:delta` the chunks
  # that did land are counted twice, which is why these sinks default to
  # cumulative and say so.
  defp send_all(chunks, resource, state) do
    Enum.reduce_while(chunks, :ok, fn metrics, :ok ->
      payload = finalize(envelope(metrics, resource, state))

      case state.transport.send(payload, state.transport_state) do
        :ok -> {:cont, :ok}
        {:error, _signature, _message} = error -> {:halt, error}
      end
    end)
  end

  defp encode(snapshot, %{encoding: :otlp_proto} = state), do: Encode.encode(snapshot, state)
  defp encode(snapshot, %{encoding: :otlp_json} = state), do: Json.encode(snapshot, state)
  defp encode(snapshot, %{encoding: :avro} = state), do: Avro.Encode.encode(snapshot, state)

  defp encode(snapshot, %{encoding: :clickhouse} = state),
    do: ClickHouse.Encode.encode(snapshot, state)

  # OTLP nests its points under one resource and scope, so a chunk has to be
  # re-wrapped to stay a decodable request. Avro is flat and already carries
  # the resource on every row, so a chunk only needs framing.
  defp envelope(metrics, resource, %{encoding: :otlp_proto} = state),
    do: Proto.request(resource, state.scope, metrics)

  defp envelope(metrics, resource, %{encoding: :otlp_json} = state),
    do: Json.request(resource, state.scope, metrics)

  defp envelope(datums, _resource, %{encoding: :avro} = state),
    do: Avro.Encode.frame(datums, state.avro_framing, schema_id: state.avro_schema_id)

  # ClickHouse addresses a table rather than a stream, and the four metric
  # types live in four tables, so a chunk carries the table it belongs to and
  # the transport turns that into one `INSERT`. `chunk/2` never mixes tables.
  # `budget/2` measures this to learn what a chunk's rows have to fit around.
  # The header differs per table, so the empty envelope is the *largest* of
  # them: a budget that is too generous makes every insert fail forever, and
  # one that is a few hundred bytes tight costs nothing.
  defp envelope([], _resource, %{encoding: :clickhouse}),
    do:
      Enum.max_by(ClickHouse.Schema.kinds(), &byte_size(ClickHouse.Schema.header(&1)))
      |> ClickHouse.Schema.header()

  defp envelope([{kind, _} | _] = rows, _resource, %{encoding: :clickhouse}) do
    {kind, [ClickHouse.Schema.header(kind), Enum.map(rows, &elem(&1, 1))]}
  end

  # `:clickhouse` is not a general-purpose encoding: its payloads are tagged
  # with a destination table, and only `Caliper.Sink.ClickHouse`'s transport
  # knows what to do with one. Setting it on a Kafka or Pub/Sub sink used to
  # be accepted at boot and then hand that transport a tuple where it expects
  # bytes, which fails on the first export rather than in configuration.
  @tagged_encodings [:clickhouse]

  defp encoding(opts) do
    sink = Keyword.get(opts, :sink)

    case Keyword.get(opts, :encoding, :otlp_proto) do
      :clickhouse when sink != :clickhouse ->
        raise ArgumentError,
              "encoding :clickhouse writes to ClickHouse tables and is only valid on " <>
                "Caliper.Sink.ClickHouse; #{inspect(sink)} needs one of " <>
                "#{inspect(@encodings -- @tagged_encodings)}"

      encoding when encoding in @encodings ->
        encoding

      other ->
        raise ArgumentError,
              "unknown encoding #{inspect(other)}; expected one of #{inspect(@encodings)}"
    end
  end

  defp max_payload_bytes(state) do
    if function_exported?(state.transport, :max_payload_bytes, 1) do
      state.transport.max_payload_bytes(state.transport_state)
    else
      :infinity
    end
  end

  # The number of bytes a chunk's metrics may occupy: the transport's limit
  # less the envelope that wraps them.
  #
  # The envelope is *measured*, by encoding it once per export around an empty
  # metric list, rather than assumed. It was a fixed 4 KB allowance, which is
  # two bugs in one: wasteful for protobuf, where the envelope is tens of
  # bytes, and wrong for a reporter whose resource attributes exceed it — the
  # budget would then be larger than the space actually available and every
  # message would be rejected by the broker, forever, with nothing in the code
  # able to notice.
  defp budget(resource, state) do
    case max_payload_bytes(state) do
      :infinity -> :infinity
      max -> max(max - measure(envelope([], resource, state)), 1)
    end
  end

  # Splits encoded metrics so each OTLP request stays under the transport's
  # message limit. Measured on the encoded metric itself rather than estimated
  # from series counts, because a histogram with 20 buckets and a counter with
  # none differ by two orders of magnitude.
  #
  # `budget` is already net of the envelope.
  @doc false
  def chunk([], _budget), do: []

  # Tagged items address different destinations — a ClickHouse table, say —
  # so a chunk may never mix tags, whatever the budget. Grouping first and
  # splitting within each group keeps that true while still splitting a
  # single destination that is too large for one message.
  def chunk([{_tag, _item} | _] = tagged, budget) do
    tagged
    |> Enum.group_by(&elem(&1, 0))
    |> Enum.flat_map(fn {_tag, items} -> chunk_by_size(items, budget) end)
  end

  def chunk(metrics, budget), do: chunk_by_size(metrics, budget)

  defp chunk_by_size(metrics, :infinity), do: [metrics]

  defp chunk_by_size(metrics, budget) do
    {chunks, current, _size} =
      Enum.reduce(metrics, {[], [], 0}, fn metric, {chunks, current, size} ->
        metric_size = measure(metric)

        cond do
          current == [] ->
            {chunks, [metric], metric_size}

          size + metric_size > budget ->
            {[Enum.reverse(current) | chunks], [metric], metric_size}

          true ->
            {chunks, [metric | current], size + metric_size}
        end
      end)

    # A single metric larger than the budget still goes out alone: splitting a
    # metric's data points would need the encoder, and a broker rejecting one
    # oversized metric is a clearer failure than silently dropping it here.
    Enum.reverse([Enum.reverse(current) | chunks])
  end

  # A transport is handed bytes. An encoding whose payload has a destination
  # keeps it alongside them rather than in the transport's configuration,
  # because one export writes to several and the transport cannot know which.
  defp finalize({tag, iodata}), do: {tag, IO.iodata_to_binary(iodata)}
  defp finalize(iodata), do: IO.iodata_to_binary(iodata)

  defp put_resource(snapshot, resource) when map_size(resource) == 0, do: snapshot

  defp put_resource(snapshot, resource),
    do: %{snapshot | resource: Map.merge(snapshot.resource, resource)}

  # Every encoder hands back iodata, so one measure covers all of them. A
  # tagged item is measured on its payload: the tag is a routing atom that
  # never reaches the wire.
  defp measure({_tag, item}), do: IO.iodata_length(item)
  defp measure(metric), do: IO.iodata_length(metric)

  # The delta checkpoint is the sink's only record of what the far side has
  # already seen, so it may only advance once the far side has it.
  #
  # Retaining it on failure is what makes a `:delta` sink lossless across an
  # outage: the next export diffs against the same `prev` and reuses the same
  # `window_start`, so the two windows merge into one wider window carrying the
  # sum of both. Delta windows must tile without gaps, and this is exactly that
  # — not a retry of the old payload, but a new one that subsumes it.
  #
  # Advancing it unconditionally would discard every increment in the failed
  # window permanently, because storage is cumulative and the next diff would
  # start from the reading the far side never received.
  #
  # Memory is unaffected by outage length: `prev` holds one entry per series
  # whatever happens, so there is no queue to bound and nothing to drop.
  defp commit(state, prev, time_unix_nano),
    do: %{state | prev: prev, window_start: time_unix_nano}

  # ---------------------------------------------------------------------------
  # Fault reporting
  # ---------------------------------------------------------------------------

  # An outage lasts minutes and the export loop runs every few seconds, so
  # logging each failure turns one incident into hundreds of identical lines —
  # and, with `Caliper.Integrations.Logger` attached, into a warning rate that
  # looks like an application problem. Identical consecutive failures collapse
  # into one line, a heartbeat while it persists, and a recovery line carrying
  # what was missed.
  @repeat_after :timer.minutes(5)

  defp report(:ok, %{fault: nil} = state), do: state

  defp report(:ok, %{fault: fault} = state) do
    Logger.info(
      "Caliper #{state.label}: #{target(state)} recovered after #{fault.count} failed " <>
        "#{noun(fault.count)} over #{seconds_since(fault.since)}s"
    )

    %{state | fault: nil}
  end

  defp report({:error, signature, message}, %{fault: %{signature: signature} = fault} = state) do
    now = System.monotonic_time(:millisecond)
    fault = %{fault | count: fault.count + 1}

    if now - fault.last_logged >= @repeat_after do
      Logger.warning(
        "Caliper #{state.label}: #{message} (still failing: #{fault.count} " <>
          "#{noun(fault.count)} over #{seconds_since(fault.since)}s)"
      )

      %{state | fault: %{fault | last_logged: now}}
    else
      %{state | fault: fault}
    end
  end

  # Either the first failure or a different one: a 503 that becomes a timeout
  # is new information and must not be swallowed by the previous fault.
  defp report({:error, signature, message}, state) do
    Logger.warning("Caliper #{state.label}: " <> message)
    now = System.monotonic_time(:millisecond)

    %{state | fault: %{signature: signature, count: 1, since: now, last_logged: now}}
  end

  # Before the first successful connect there is no transport state to ask,
  # and the sink's own label is the only thing it can honestly name.
  defp target(%{transport_state: nil, label: label}), do: label
  defp target(state), do: state.transport.target(state.transport_state)

  defp noun(1), do: "export"
  defp noun(_), do: "exports"

  defp seconds_since(start),
    do: div(System.monotonic_time(:millisecond) - start, 1_000)
end
