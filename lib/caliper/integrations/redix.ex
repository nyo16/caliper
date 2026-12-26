defmodule Caliper.Integrations.Redix do
  @moduledoc """
  Redis metrics from `Redix.Telemetry`: pipeline latency and verb mix,
  connection churn, and the cluster topology events.

      integration Caliper.Integrations.Redix

  Redix's event prefix is fixed at `[:redix | _]` and is not configurable, so
  this integration takes no prefix option.

  ## The command label is the verb, and only the verb

  `metadata.commands` is the *whole* pipeline, arguments included:

      [["SET", "user:42:session", "eyJhbGciOi..."]]

  Keys and values. Anything that turns that into a label ships session tokens
  into Prometheus label values, permanently, with unbounded cardinality. This
  integration extracts `hd(hd(commands))`, upcased, in library code, and
  deliberately offers **no generic metadata passthrough and no `:additional_tags`
  option** — there is no safe way to let a caller reach the rest of that list.
  `:result`, `:reason` and `:extra_metadata` are not exported for the same
  reason.

  A pipeline carries several commands and is one event, so the `command` tag is
  the *first* verb in the pipeline. The `commands` metric sums
  `length(commands)` and is the one to use for throughput: counting events
  under-reports by the batch factor.

  ## Two events that are not what their names suggest

    * **There is no `[:redix, :pipeline, :exception]`.** A Redis error or a
      connection error finishes the span normally; `[:redix, :pipeline, :stop]`
      then carries `:kind` and `:reason`, which are *absent* on success. The
      `status` tag is that presence check, so one event feeds both outcomes.

    * **There is no `[:redix, :reconnection]` event.** A reconnection is
      `[:redix, :connection]` with `reconnection: true`, which is why
      `connections` is tagged by `reconnection` rather than split into two
      families. `connections{reconnection="true"}` is the reconnect-storm
      signal; `disconnections` and `failed_connections` are the ones to page on.

  `[:redix, :failed_connection]` carries **either** `:address` **or**
  `:sentinel_address`, never both, so the `address` tag reads whichever is
  present instead of assuming the common one.

  ## Cluster

  `Redix.Cluster` emits a set of events nothing else in the ecosystem models:
  slot redirections, topology refreshes and node connection failures. They are
  attached unconditionally. Redix's docs reserve the right to add events in a
  minor version, and attaching to an event that a given version never emits
  costs nothing at all — a handler that never fires — so a Redix without
  cluster support simply leaves these metrics at zero rather than needing a
  version check.

  `[:redix, :cluster, :topology_change]` fires on **every** refresh interval
  whether or not the topology moved, so alert on
  `cluster_topology_refreshes{changed="true"}`; the unfiltered series is a
  heartbeat. `nodes`/`node_info` are lists of node descriptions and are not
  tagged.

  `Redix.Telemetry.attach_default_handler/0` only logs; it does not conflict
  with these handlers.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:max_series` — cardinality cap per metric, default `500`
  """

  use Caliper.Integration, name: :redix, requires: Redix, prefix: [:redix]

  @unknown "unknown"

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 500, doc: "Cardinality cap per metric.")

  event [:redix, :pipeline, :stop] do
    tag(:connection, from: :connection_name, default: "unnamed")
    tag(:command, fun: &__MODULE__.command/1)
    tag(:status, fun: &__MODULE__.status/1, values: [:ok, :error])

    counter(:pipelines,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Pipelines sent to Redis. One pipeline can carry many commands."
    )

    # The command count, not the pipeline count, is Redis throughput: a
    # pipeline of fifty commands is one event.
    sum(:commands,
      measure: &__MODULE__.command_count/2,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Commands sent to Redis, summed across pipelines."
    )

    histogram(:pipeline_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Round trip time of a pipeline, from send to full response."
    )
  end

  event [:redix, :connection] do
    tag(:connection, from: :connection_name, default: "unnamed")
    tag(:reconnection, values: [true, false])

    counter(:connections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Connections established. reconnection=\"true\" is a reconnect, not a first connect."
    )
  end

  event [:redix, :disconnection] do
    tag(:connection, from: :connection_name, default: "unnamed")
    tag(:reason, fun: &__MODULE__.reason/1)

    counter(:disconnections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Established connections that dropped."
    )
  end

  event [:redix, :failed_connection] do
    tag(:connection, from: :connection_name, default: "unnamed")
    tag(:address, fun: &__MODULE__.address/1)
    tag(:reason, fun: &__MODULE__.reason/1)

    counter(:failed_connections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Connection attempts that never completed."
    )
  end

  event [:redix, :cluster, :redirection] do
    tag(:cluster)
    tag(:type, values: [:moved, :ask])

    counter(:cluster_redirections,
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Slot redirections followed. MOVED means the slot moved; " <>
          "ASK is a transient hint during a migration."
    )
  end

  event [:redix, :cluster, :topology_change] do
    tag(:cluster)

    counter(:cluster_topology_refreshes,
      tags: [changed: [true, false]],
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Topology refreshes that completed. Fires on every refresh interval, " <>
          "so only changed=\"true\" is a topology move."
    )

    gauge(:cluster_nodes,
      measure: :node_count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Nodes the last topology refresh discovered."
    )
  end

  event [:redix, :cluster, :node_connection_failed] do
    tag(:cluster)
    tag(:address)
    tag(:kind, values: [:start_failed, :parked])

    counter(:cluster_node_failures,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Cluster node connections that failed to start or were parked."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  @doc """
  The Redis verb of a pipeline: the first word of its first command, upcased.

  Nothing else from `metadata.commands` is read. The rest of the list is the
  key and the argument values.
  """
  @spec command(map()) :: String.t()
  def command(metadata)

  def command(%{commands: [[verb | _args] | _rest]}) when is_binary(verb), do: upcase(verb)

  # Redix accepts iodata command parts, so the verb is not always a binary.
  def command(%{commands: [[verb | _args] | _rest]}) when is_list(verb),
    do: verb |> IO.iodata_to_binary() |> upcase()

  def command(_metadata), do: @unknown

  @doc """
  Outcome of a pipeline.

  Redis and connection errors finish the span, so `:stop` covers both; `:kind`
  is present only on the error path.
  """
  @spec status(map()) :: :ok | :error
  def status(metadata)

  def status(%{kind: _kind}), do: :error
  def status(_metadata), do: :ok

  @doc """
  The class of a connection failure, bounded to an atom or a module name.

  `Redix.ConnectionError` wraps a small set of POSIX-ish atoms (`:closed`,
  `:timeout`, `:econnrefused`); the struct itself is never exported, because
  its message carries the address.
  """
  @spec reason(map()) :: atom() | String.t()
  def reason(metadata)

  def reason(%{reason: %{__struct__: module} = error}) do
    case error do
      %{reason: reason} when is_atom(reason) and not is_nil(reason) -> reason
      _other -> module
    end
  end

  def reason(%{reason: reason}) when is_atom(reason) and not is_nil(reason), do: reason
  def reason(_metadata), do: @unknown

  @doc """
  The address a failed connection was aimed at.

  `[:redix, :failed_connection]` carries `:address` for a direct connection and
  `:sentinel_address` when the failure was against a sentinel.
  """
  @spec address(map()) :: String.t()
  def address(metadata)

  def address(%{address: address}) when is_binary(address), do: address
  def address(%{sentinel_address: address}) when is_binary(address), do: address
  def address(_metadata), do: @unknown

  @doc "Number of commands in a pipeline, which is what Redis actually executed."
  @spec command_count(map(), map()) :: non_neg_integer()
  def command_count(measurements, metadata)

  def command_count(_measurements, %{commands: commands}) when is_list(commands),
    do: length(commands)

  def command_count(_measurements, _metadata), do: 1

  # Verbs are conventionally already uppercase, and `String.upcase/1` allocates
  # a fresh binary even when it changes nothing. Scanning for a lowercase byte
  # is cheaper than that allocation on every command.
  defp upcase(verb) do
    if upcased?(verb), do: verb, else: String.upcase(verb)
  end

  defp upcased?(<<c, rest::binary>>) when c < ?a or c > ?z, do: upcased?(rest)
  defp upcased?(<<>>), do: true
  defp upcased?(_verb), do: false
end
