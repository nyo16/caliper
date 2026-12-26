defmodule Caliper.Integrations.Distribution do
  @moduledoc """
  Erlang distribution and cluster health.

  Nothing in the Elixir metrics ecosystem exports the distribution channel's
  *queue depth*, which is the metric that precedes a `busy_dist_port` stall —
  the failure where a node freezes because a peer cannot drain fast enough.
  By the time you notice it in latency, the cluster has already wedged.

  Polled only. All of it is cheap BIF work:

    * `:erlang.system_info(:dist_ctrl)` gives `[{node, port | pid}]`;
    * `:erlang.port_info(port, :queue_size)` is the pending-bytes depth per peer;
    * `:inet.getstat(port, [:send_oct, :recv_oct])` gives per-peer traffic.

  A distribution controller is a *port* under the default `inet_tcp_dist` and a
  *pid* under alternative carriers (TLS, `inet_tls_dist`). Pid-backed
  controllers expose no port statistics, so those peers report queue depth from
  `Process.info(pid, :message_queue_len)` and no byte counters. The moduledoc
  of `:erlang.system_info/1` is the only documentation of this shape.

  ## Node churn

  Up/down transitions are derived by diffing the connected-node set between
  polls rather than by `:net_kernel.monitor_nodes/2`, which would need a process
  of its own and a mailbox. The trade is explicit: a node that leaves and
  rejoins **between two polls is not counted**. For a 5-second poll on a cluster
  that is not flapping, the counters are exact; if you need every transition,
  monitor nodes yourself and record into a Caliper handle.

  ## Options

    * `:poll_rate` — default 5 000 ms.
    * `:peer_tag` — tag per-peer metrics with the peer node name. Default
      `true`. Turn it off on a cluster with high node churn (k8s rolling
      deploys mint a new node name per pod) and keep the aggregate only.
    * `:max_series` — cardinality cap on per-peer metrics, default 200.
  """

  use Caliper.Integration, name: :distribution, prefix: [:dist]

  option(:poll_rate, default: 5_000, doc: "Poll interval in milliseconds.")
  option(:peer_tag, default: true, doc: "Tag per-peer metrics with the peer node name.")
  option(:max_series, default: 200, doc: "Cardinality cap on per-peer metrics.")

  @table :caliper_distribution_state

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:connected_nodes,
      measure: {__MODULE__, :connected_nodes, []},
      tags: [type: [:visible, :hidden]],
      doc: "Nodes currently connected, by connection type."
    )

    gauge(:alive,
      measure: {__MODULE__, :alive, []},
      doc: "1 when distribution is started, 0 when the node is not alive."
    )

    gauge(:net_ticktime_seconds,
      measure: {__MODULE__, :net_ticktime, []},
      unit: :second,
      doc: "Configured net tick time. A peer silent for this long is disconnected."
    )

    gauge(:channel_queue_bytes,
      measure: {__MODULE__, :queue_sizes, [opts]},
      unit: :byte,
      tags: peer_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Bytes queued on each distribution channel. Sustained growth precedes a busy_dist_port stall."
    )

    sum(:channel_sent_bytes,
      measure: {__MODULE__, :sent_bytes, [opts]},
      unit: :byte,
      monotonic: true,
      tags: peer_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Bytes written to each distribution channel."
    )

    sum(:channel_received_bytes,
      measure: {__MODULE__, :received_bytes, [opts]},
      unit: :byte,
      monotonic: true,
      tags: peer_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Bytes read from each distribution channel."
    )

    sum(:node_transitions,
      measure: {__MODULE__, :transitions, []},
      monotonic: true,
      tags: [direction: [:up, :down]],
      doc: "Nodes that joined or left the cluster, sampled between polls."
    )
  end

  @doc false
  def peer_tags(opts), do: if(Keyword.fetch!(opts, :peer_tag), do: [:peer], else: [])

  # ---------------------------------------------------------------------------

  @doc false
  def alive, do: if(Node.alive?(), do: 1, else: 0)

  @doc false
  def connected_nodes do
    [
      {[type: :visible], length(Node.list(:visible))},
      {[type: :hidden], length(Node.list(:hidden))}
    ]
  end

  @doc false
  def net_ticktime do
    case :net_kernel.get_net_ticktime() do
      t when is_integer(t) -> t
      {:ongoing_change_to, t} -> t
      _ -> :skip
    end
  end

  @doc false
  def queue_sizes(opts), do: per_peer(opts, &queue_size/1)

  defp queue_size(port) when is_port(port) do
    case :erlang.port_info(port, :queue_size) do
      {:queue_size, n} -> n
      _ -> nil
    end
  end

  # An alternative distribution carrier (TLS) is driven by a process, not a
  # port. Its mailbox depth is the closest equivalent signal.
  defp queue_size(pid) when is_pid(pid) do
    case Process.info(pid, :message_queue_len) do
      {:message_queue_len, n} -> n
      _ -> nil
    end
  end

  @doc false
  def sent_bytes(opts), do: delta_stat(opts, :send_oct)

  @doc false
  def received_bytes(opts), do: delta_stat(opts, :recv_oct)

  # `:inet.getstat/2` is cumulative per socket, and a reconnect resets it to
  # zero on a brand new port. Emitting the delta (and dropping a negative one,
  # which can only mean a reconnect) keeps the exported counter monotonic.
  defp delta_stat(opts, key) do
    current =
      opts
      |> peers()
      |> Enum.flat_map(fn {node, ctrl} ->
        case stat(ctrl, key) do
          nil -> []
          value -> [{node, value}]
        end
      end)
      |> Map.new()

    previous = fetch(key, %{})
    store(key, current)

    # A peer seen for the first time contributes 0 rather than nothing, so the
    # series exists from the moment the link does. A negative delta can only
    # mean the socket was replaced by a reconnect, which resets `:inet`'s
    # cumulative counters; dropping it keeps the exported counter monotonic.
    for {node, value} <- current,
        delta = value - Map.get(previous, node, value),
        delta >= 0 do
      {peer_kw(opts, node), delta}
    end
  end

  defp stat(port, key) when is_port(port) do
    case :inet.getstat(port, [key]) do
      {:ok, [{^key, value}]} -> value
      _ -> nil
    end
  end

  defp stat(_pid, _key), do: nil

  defp per_peer(opts, fun) do
    opts
    |> peers()
    |> Enum.flat_map(fn {node, ctrl} ->
      case fun.(ctrl) do
        nil -> []
        value -> [{peer_kw(opts, node), value}]
      end
    end)
  end

  # `:dist_ctrl` always returns a list — `[]` on a node that was never
  # distributed — so there is nothing to normalize. The rescue stays because
  # the argument is undocumented and a future OTP could reject it; losing one
  # poll is better than taking the poller down.
  defp peers(_opts) do
    :erlang.system_info(:dist_ctrl)
  rescue
    _ -> []
  end

  defp peer_kw(opts, node) do
    if Keyword.fetch!(opts, :peer_tag), do: [peer: node], else: []
  end

  # Poll-to-poll state lives in ETS, not `:persistent_term`: a `put` there
  # triggers a global scan of every process heap, which is fine once at boot
  # and unacceptable every five seconds.
  defp table do
    case :ets.whereis(@table) do
      :undefined ->
        :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])

      tid ->
        tid
    end
  rescue
    ArgumentError -> :ets.whereis(@table)
  end

  defp fetch(key, default), do: :ets.lookup_element(table(), key, 2, default)

  defp store(key, value), do: :ets.insert(table(), {key, value})

  @doc false
  def transitions do
    current = MapSet.new(Node.list(:known))
    previous = fetch(:nodes, nil)
    store(:nodes, current)

    case previous do
      nil ->
        :skip

      previous ->
        [
          {[direction: :up], MapSet.size(MapSet.difference(current, previous))},
          {[direction: :down], MapSet.size(MapSet.difference(previous, current))}
        ]
    end
  end
end
