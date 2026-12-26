defmodule Caliper.Sink.StatsD do
  @moduledoc """
  StatsD / DogStatsD over UDP or a Unix datagram socket.

      sink Caliper.Sink.StatsD,
        host: "127.0.0.1",
        port: 8125,
        formatter: :datadog,
        export_interval: 10_000

  ## Periodic, not per-event

  `TelemetryMetricsStatsd` sends **one datagram per metric per telemetry event**,
  straight from the handler. At a few thousand events a second that is a syscall
  per metric per event on the request path, and the usual mitigation — sampling —
  destroys the shape of the distribution it is meant to preserve.

  This sink reads a snapshot on a timer and packs lines into the smallest number
  of datagrams that fit the MTU, the way `peep` does. Nothing touches the socket
  on the observe path.

  ## Deltas without a shadow copy

  StatsD counters are deltas. `peep` computes them by keeping a full second copy
  of every series and diffing it each flush. Here the previous value is a single
  number per series in this process's state, and the diff is `O(series)` over
  values that were going to be read anyway.

  ## Distributions

  Histograms are emitted one line per non-empty `le` bucket, with the bucket's
  upper bound as the value and `|@<1/count>` as the sample rate — the standard
  trick for replaying a histogram into a StatsD backend without sending every
  original sample.

  ## Options

    * `:host` / `:port` — UDP target, default `127.0.0.1:8125`.
    * `:socket_path` — a Unix datagram socket, used instead of host/port.
    * `:formatter` — `:standard` (default) or `:datadog`. Standard StatsD has no
      tag syntax, so tags are appended to the metric name with `.`; DogStatsD
      uses the `|#k:v` suffix.
    * `:mtu` — default 1432, the largest payload that fits an Ethernet frame
      without fragmenting.
    * `:export_interval` — default 10_000 ms.
    * `:prefix` — prepended to every metric name.
  """

  use GenServer

  require Logger

  @behaviour Caliper.Sink

  alias Caliper.Histogram
  alias Caliper.Metric
  alias Caliper.Naming
  alias Caliper.Snapshot

  @impl Caliper.Sink
  def name, do: :statsd

  @impl Caliper.Sink
  def capabilities, do: [:counter, :sum, :gauge, :histogram, :delta]

  @impl Caliper.Sink
  def child_spec(reporter, opts) do
    Supervisor.child_spec({__MODULE__, Keyword.put(opts, :reporter, reporter)},
      id: {__MODULE__, reporter}
    )
  end

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts,
      # One atom per reporter, at boot, derived from a module name already in
      # the supervision tree. `safe_concat/2` would raise on first boot.
      # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
      name: Module.concat(Keyword.fetch!(opts, :reporter), StatsD)
    )
  end

  @doc "Flushes immediately. Returns the packets that were sent."
  # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
  def flush(reporter), do: GenServer.call(Module.concat(reporter, StatsD), :flush, 30_000)

  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    target = target(opts)
    {:ok, socket} = open(target)

    state = %{
      reporter: Keyword.fetch!(opts, :reporter),
      socket: socket,
      target: target,
      formatter: Keyword.get(opts, :formatter, :standard),
      mtu: Keyword.get(opts, :mtu, 1432),
      interval: Keyword.get(opts, :export_interval, 10_000),
      prefix: Keyword.get(opts, :prefix, ""),
      prev: %{},
      fault: nil
    }

    Process.send_after(self(), :export, state.interval)
    {:ok, state}
  end

  @impl true
  def handle_info(:export, state) do
    state = export(state)
    Process.send_after(self(), :export, state.interval)
    {:noreply, state}
  end

  @impl true
  def handle_call(:flush, _from, state) do
    {packets, pending, state} = build(state)
    {:reply, Enum.map(packets, &elem(&1, 0)), send_packets(packets, pending, state)}
  end

  @impl true
  def terminate(_reason, %{socket: socket}), do: :gen_udp.close(socket)

  defp export(state) do
    {packets, pending, state} = build(state)
    send_packets(packets, pending, state)
  end

  # One flush is many packets, so logging per packet turns a single unreachable
  # daemon into dozens of identical lines every interval. Reported like the
  # poller's failures: once per distinct cause, then on recovery.
  # Nothing to send is not evidence that the daemon came back.
  defp send_packets([], _pending, state), do: state

  defp send_packets(packets, pending, state) do
    {result, acked} =
      Enum.reduce(packets, {:ok, []}, fn {packet, keys}, {acc, acked} ->
        case send_packet(packet, state) do
          :ok -> {acc, [keys | acked]}
          error -> {error, acked}
        end
      end)

    state = report(result, state)

    # Only the series the socket actually accepted may advance their
    # checkpoint. Committing all of them would discard the increments in a
    # rejected packet; committing none would resend the accepted ones and
    # inflate those counters on the next flush. A partial flush is the normal
    # shape of `:enobufs` under load — the kernel buffer fills partway through
    # — so neither whole-flush answer is good enough.
    #
    # UDP still offers no delivery guarantee: this makes the sink exact with
    # respect to what the socket accepted, which is the only thing it can
    # observe.
    acked = acked |> Enum.concat() |> MapSet.new()
    %{state | prev: Map.merge(state.prev, Map.take(pending, MapSet.to_list(acked)))}
  end

  defp report(:ok, %{fault: nil} = state), do: state

  defp report(:ok, %{fault: fault} = state) do
    Logger.info(
      "Caliper StatsD: #{describe(state.target)} recovered after #{fault.count} failed flushes"
    )

    %{state | fault: nil}
  end

  defp report({:error, reason}, %{fault: %{reason: reason} = fault} = state) do
    %{state | fault: %{fault | count: fault.count + 1}}
  end

  defp report({:error, reason}, state) do
    Logger.warning("Caliper StatsD: send to #{describe(state.target)} failed: #{inspect(reason)}")

    %{state | fault: %{reason: reason, count: 1}}
  end

  defp describe({:udp, host, port}), do: "#{:inet.ntoa(host) |> to_string()}:#{port}"
  defp describe({:unix, path}), do: path

  # ---------------------------------------------------------------------------
  # Line building
  # ---------------------------------------------------------------------------

  # Returns the packets, each tagged with the series whose checkpoint it
  # carries, and the checkpoint values those series would advance to. Nothing
  # is committed here: `send_packets/3` decides, per packet, what the socket
  # accepted.
  @doc false
  def build(state) do
    snapshot = Snapshot.take(state.reporter, sink: :statsd)

    {lines, pending} =
      Enum.flat_map_reduce(snapshot.series, %{}, fn series, pending ->
        lines(series, state, pending)
      end)

    {pack(lines, state), pending, state}
  end

  # A gauge carries no checkpoint: it is absolute, so a dropped packet costs
  # one sample of a value the next flush restates in full.
  defp lines(%{metric: %Metric{kind: :gauge} = m} = s, state, pending) do
    {:scalar, value} = s.point
    {[{nil, line(m, s, value * m.scale, "g", state, nil)}], pending}
  end

  defp lines(%{metric: %Metric{kind: kind} = m} = s, state, pending)
       when kind in [:counter, :sum] do
    {:scalar, value} = s.point
    value = value * m.scale
    key = {m.id, s.tags}
    delta = value - Map.get(state.prev, key, 0)
    pending = Map.put(pending, key, value)

    if delta == 0, do: {[], pending}, else: {[{key, line(m, s, delta, "c", state, nil)}], pending}
  end

  defp lines(%{metric: %Metric{kind: :histogram} = m} = s, state, pending) do
    {:histogram, read} = s.point
    key = {m.id, s.tags}
    previous = Map.get(state.prev, key)
    pending = Map.put(pending, key, read)

    buckets = bucket_deltas(read, previous, m)
    total = buckets |> Enum.map(&elem(&1, 1)) |> Enum.sum()

    if total == 0 do
      {[], pending}
    else
      rate = 1.0 / total

      lines =
        Enum.map(buckets, fn {bound, _count} ->
          {key, line(m, s, bound, "h", state, rate)}
        end)

      {lines, pending}
    end
  end

  # One line per non-empty bucket, valued at the bucket's upper bound. Replays
  # the distribution's shape into StatsD without replaying every sample.
  defp bucket_deltas(read, previous, metric) do
    current = Histogram.le_buckets(read, metric.scale) |> non_cumulative()

    deltas =
      case previous do
        nil ->
          current

        prev ->
          Enum.zip_with(current, non_cumulative(Histogram.le_buckets(prev, metric.scale)), fn {b,
                                                                                               c},
                                                                                              {_,
                                                                                               p} ->
            {b, c - p}
          end)
      end

    Enum.reject(deltas, fn {_bound, count} -> count <= 0 end)
  end

  defp non_cumulative(cumulative) do
    {out, _} =
      Enum.map_reduce(cumulative, 0, fn {bound, running}, prev ->
        {{bound, running - prev}, running}
      end)

    out
  end

  defp line(metric, series, value, type, state, rate) do
    {name, tag_suffix} = render_name(metric, series, state)

    [
      state.prefix,
      name,
      ?:,
      Naming.number(value),
      ?|,
      type,
      sample_rate(rate),
      tag_suffix,
      ?\n
    ]
  end

  defp sample_rate(nil), do: []
  defp sample_rate(rate), do: ["|@", Naming.number(rate)]

  defp render_name(metric, %{tags: tags}, %{formatter: :datadog}) do
    suffix =
      case metric.tags do
        [] ->
          []

        keys ->
          [
            "|#",
            Enum.map_intersperse(zip(keys, tags), ?,, fn {k, v} ->
              [to_string(k), ?:, Naming.to_str(v)]
            end)
          ]
      end

    {statsd_name(metric), suffix}
  end

  # Plain StatsD has no tag syntax: fold the values into the name, which is what
  # every StatsD-era dashboard already expects.
  defp render_name(metric, %{tags: tags}, _state) do
    name =
      case metric.tags do
        [] ->
          statsd_name(metric)

        keys ->
          [statsd_name(metric), Enum.map(zip(keys, tags), fn {_k, v} -> [?., sanitize(v)] end)]
      end

    {name, []}
  end

  defp zip(keys, tags), do: Enum.with_index(keys, fn key, i -> {key, elem(tags, i)} end)

  defp statsd_name(%Metric{name: segments}), do: Enum.map_join(segments, ".", &to_string/1)

  defp sanitize(value) do
    value |> Naming.to_str() |> String.replace(~r/[.:|@\s]/, "_")
  end

  # ---------------------------------------------------------------------------
  # Packing and transport
  # ---------------------------------------------------------------------------

  # Packs `{key, line}` pairs into the fewest datagrams that fit the MTU,
  # tagging each packet with the keys it carries so delivery can be accounted
  # for per series.
  @doc false
  def pack(lines, %{mtu: mtu} = state), do: pack(lines, mtu, state, [], [], [], 0)

  def pack(lines, mtu) when is_integer(mtu),
    do: pack(lines, mtu, nil, [], [], [], 0)

  defp pack([], _mtu, _state, current, keys, packets, _size),
    do: Enum.reverse(packets) ++ flush_current(current, keys)

  defp pack([{key, line} | rest], mtu, state, current, keys, packets, size) do
    len = IO.iodata_length(line)

    cond do
      # A single line wider than the MTU can never be sent. Dropping it
      # silently makes one over-long metric name look like a metric that is
      # never incremented, so it is reported — once, like any other fault —
      # and its checkpoint is not acknowledged.
      len > mtu ->
        oversized(line, len, mtu, state)
        pack(rest, mtu, state, current, keys, packets, size)

      size + len > mtu ->
        packets = [{IO.iodata_to_binary(Enum.reverse(current)), keys} | packets]
        pack(rest, mtu, state, [line], List.wrap(key), packets, len)

      true ->
        keys = if key, do: [key | keys], else: keys
        pack(rest, mtu, state, [line | current], keys, packets, size + len)
    end
  end

  defp flush_current([], _keys), do: []

  defp flush_current(current, keys),
    do: [{IO.iodata_to_binary(Enum.reverse(current)), keys}]

  defp oversized(_line, _len, _mtu, nil), do: :ok

  defp oversized(line, len, mtu, _state) do
    name = line |> IO.iodata_to_binary() |> String.split(":", parts: 2) |> hd()

    Logger.warning(
      "Caliper StatsD: dropping #{name} — one line is #{len} bytes, over the #{mtu} byte MTU"
    )
  end

  # The socket must be opened in the address family it will send to: a
  # `{:local, path}` destination on an inet socket makes `:inet_udp.send/4`
  # raise rather than return an error, which takes the sink down on the first
  # flush instead of reporting an unreachable daemon.
  defp open({:unix, _path}), do: :gen_udp.open(0, [:binary, :local, active: false])
  defp open({:udp, _host, _port}), do: :gen_udp.open(0, [:binary, active: false])

  defp send_packet(packet, %{socket: socket, target: {:udp, host, port}}),
    do: :gen_udp.send(socket, host, port, packet)

  defp send_packet(packet, %{socket: socket, target: {:unix, path}}),
    do: :gen_udp.send(socket, {:local, path}, 0, packet)

  defp target(opts) do
    case Keyword.get(opts, :socket_path) do
      nil ->
        host = opts |> Keyword.get(:host, "127.0.0.1") |> String.to_charlist()
        {:udp, host, Keyword.get(opts, :port, 8125)}

      path ->
        {:unix, path}
    end
  end
end
