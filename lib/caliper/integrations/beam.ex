defmodule Caliper.Integrations.Beam do
  @moduledoc """
  Virtual machine metrics: memory, system resources, run queues, scheduler
  utilization, garbage collection and uptime.

  Polled only — none of this is sourced from `:telemetry`.

  ## What this does that prom_ex does not

    * **Scheduler utilization.** `:erlang.statistics(:scheduler_wall_time_all)`
      is the only correct source of "how busy is this node"; OS-level CPU
      percentages count a spinning scheduler as work. prom_ex exposes scheduler
      *counts* and never the utilization, so its BEAM dashboard has no CPU
      panel that means anything. The previous sample is kept in an `:atomics`
      cell, so a poll is two BIF calls and no process of its own.

    * **One memory gauge, not nine.** `:erlang.memory/0` returns nine
      categories; they become one metric with a `kind` tag whose domain is
      enumerated, which makes it a dense slab (no ETS on write, no cardinality
      risk) and one `sum by (kind)` on the dashboard instead of nine panels.

    * **No `:ets.info/2` anywhere.** Asking a table with
      `decentralized_counters: true` for its `:size` or `:memory` forces a
      read of every scheduler's counter and is documented as very slow;
      a poller that walked `:ets.all/0` would do that for every table every
      few seconds. `:erlang.memory(:ets)` and
      `:erlang.system_info(:ets_count)` are O(1) and exact.

  ## Options

    * `:poll_rate` — poll interval in milliseconds, default `5_000`.
  """

  use Caliper.Integration, name: :beam, prefix: [:beam]

  option(:poll_rate, default: 5_000, doc: "Poll interval in milliseconds.")

  @memory_kinds [
    {:total, "total"},
    {:processes, "processes"},
    {:processes_used, "processes_used"},
    {:system, "system"},
    {:atom, "atom"},
    {:atom_used, "atom_used"},
    {:binary, "binary"},
    {:code, "code"},
    {:ets, "ets"}
  ]

  @resource_kinds ~w(process port atom ets)

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:memory,
      measure: {__MODULE__, :memory, []},
      unit: :byte,
      tags: [kind: Enum.map(@memory_kinds, &elem(&1, 1))],
      doc: "Memory allocated by the VM, by allocation category."
    )

    # Named `resources_live`, not `resource_count`: `_count` is reserved for
    # the companion series of a histogram or summary, and `promtool check
    # metrics` rejects a gauge that ends in it. The pair reads
    # `resources_live` / `resources_limit`, which is also the ratio you alert
    # on.
    gauge(:resources_live,
      measure: {__MODULE__, :resource_counts, []},
      tags: [kind: @resource_kinds],
      doc: "Live processes, ports, atoms and ETS tables."
    )

    gauge(:resources_limit,
      measure: {__MODULE__, :resource_limits, []},
      tags: [kind: @resource_kinds],
      doc: "Configured ceiling for processes, ports, atoms and ETS tables."
    )

    gauge(:run_queue_length,
      measure: {__MODULE__, :run_queues, []},
      tags: [kind: ~w(total cpu io)],
      doc: "Processes and ports ready to run, by run-queue class."
    )

    gauge(:scheduler_utilization,
      measure: {__MODULE__, :scheduler_utilization, []},
      unit: :ratio,
      tags: [type: ~w(normal dirty_cpu dirty_io)],
      doc: "Fraction of wall time the schedulers of each type spent working, 0..1."
    )

    sum(:garbage_collections,
      measure: {__MODULE__, :gc_count, []},
      monotonic: true,
      doc: "Garbage collections run since the VM started."
    )

    sum(:memory_reclaimed,
      measure: {__MODULE__, :gc_reclaimed, []},
      unit: :byte,
      monotonic: true,
      doc: "Memory reclaimed by garbage collection since the VM started."
    )

    gauge(:uptime,
      measure: {__MODULE__, :uptime, []},
      unit: :second,
      doc: "Wall-clock time since the VM started."
    )
  end

  # ---------------------------------------------------------------------------
  # Sampler state
  # ---------------------------------------------------------------------------
  #
  # Two of these measurements are deltas, so the poller needs memory between
  # calls. It lives in one `:atomics` array behind a `:persistent_term` key
  # written exactly once per VM: a GenServer would add a process and a message
  # per poll, and writing the sample itself into `:persistent_term` would
  # trigger a global heap scan every five seconds.

  @state_key {__MODULE__, :sampler}
  @slot_gc_count 1
  @slot_gc_words 2
  @slot_sched_primed 3
  @fixed_slots 3
  @unprimed -1

  # ---------------------------------------------------------------------------
  # Measurements
  # ---------------------------------------------------------------------------

  @doc false
  def memory do
    mem = :erlang.memory()
    Enum.map(@memory_kinds, fn {key, label} -> {[kind: label], Keyword.fetch!(mem, key)} end)
  end

  @doc false
  def resource_counts do
    [
      {[kind: "process"], :erlang.system_info(:process_count)},
      {[kind: "port"], :erlang.system_info(:port_count)},
      {[kind: "atom"], :erlang.system_info(:atom_count)},
      {[kind: "ets"], :erlang.system_info(:ets_count)}
    ]
  end

  @doc false
  def resource_limits do
    [
      {[kind: "process"], :erlang.system_info(:process_limit)},
      {[kind: "port"], :erlang.system_info(:port_limit)},
      {[kind: "atom"], :erlang.system_info(:atom_limit)},
      {[kind: "ets"], :erlang.system_info(:ets_limit)}
    ]
  end

  @doc false
  def run_queues do
    lengths = :erlang.statistics(:run_queue_lengths_all)

    # `run_queue_lengths_all` is the normal run queues, then the dirty-CPU
    # queue, then the dirty-IO queue. Only the dirty-IO queue is "io": work
    # sitting in it is blocked on a file or a port driver, not on a core.
    {cpu, io} = Enum.split(lengths, length(lengths) - 1)

    [
      {[kind: "total"], :erlang.statistics(:total_run_queue_lengths_all)},
      {[kind: "cpu"], Enum.sum(cpu)},
      {[kind: "io"], Enum.sum(io)}
    ]
  end

  @doc false
  def uptime do
    {total_ms, _since_last_call} = :erlang.statistics(:wall_clock)
    total_ms / 1_000
  end

  @doc """
  Scheduler utilization per scheduler type, as a ratio in `0..1`.

  Returns `:skip` on the first poll, which primes the baseline: the value is a
  delta between two samples, and a first reading against zero would report the
  average since the VM booted rather than the current load.
  """
  @spec scheduler_utilization() :: [{keyword(), float()}] | :skip
  def scheduler_utilization do
    ref = state()

    case :erlang.statistics(:scheduler_wall_time_all) do
      :undefined ->
        # The flag is reference counted against the process that set it, and
        # the VM clears it when that process dies. Re-arm it from the caller —
        # the poller, which lives as long as the reporter — and re-baseline,
        # because the counters restart from zero.
        _ = :erlang.system_flag(:scheduler_wall_time, true)
        :atomics.put(ref, @slot_sched_primed, 0)
        :skip

      samples ->
        primed? = :atomics.get(ref, @slot_sched_primed) == 1
        deltas = Enum.reduce(samples, %{}, &accumulate(&1, &2, ref))
        :atomics.put(ref, @slot_sched_primed, 1)

        if primed?, do: ratios(deltas), else: :skip
    end
  end

  @doc false
  def gc_count, do: delta(@slot_gc_count, elem(:erlang.statistics(:garbage_collection), 0))

  @doc false
  def gc_reclaimed do
    words = elem(:erlang.statistics(:garbage_collection), 1)

    case delta(@slot_gc_words, words) do
      :skip -> :skip
      reclaimed -> reclaimed * :erlang.system_info(:wordsize)
    end
  end

  defp state do
    case :persistent_term.get(@state_key, nil) do
      nil -> init_state()
      ref -> ref
    end
  end

  defp init_state do
    ref = :atomics.new(@fixed_slots + 2 * scheduler_count(), signed: true)
    :atomics.put(ref, @slot_gc_count, @unprimed)
    :atomics.put(ref, @slot_gc_words, @unprimed)
    :persistent_term.put(@state_key, ref)
    ref
  end

  defp scheduler_count do
    :erlang.system_info(:schedulers) + :erlang.system_info(:dirty_cpu_schedulers) +
      :erlang.system_info(:dirty_io_schedulers)
  end

  defp delta(slot, current) do
    ref = state()
    previous = :atomics.get(ref, slot)
    :atomics.put(ref, slot, current)

    if previous == @unprimed, do: :skip, else: current - previous
  end

  # Scheduler ids are contiguous: normal first, then dirty-CPU, then dirty-IO.
  defp accumulate({id, active, total}, acc, ref) do
    slot = @fixed_slots + 2 * (id - 1)
    active_delta = active - :atomics.get(ref, slot + 1)
    total_delta = total - :atomics.get(ref, slot + 2)

    :atomics.put(ref, slot + 1, active)
    :atomics.put(ref, slot + 2, total)

    Map.update(acc, scheduler_type(id), {active_delta, total_delta}, fn {a, t} ->
      {a + active_delta, t + total_delta}
    end)
  end

  defp scheduler_type(id) do
    normal = :erlang.system_info(:schedulers)

    cond do
      id <= normal -> "normal"
      id <= normal + :erlang.system_info(:dirty_cpu_schedulers) -> "dirty_cpu"
      true -> "dirty_io"
    end
  end

  defp ratios(deltas) do
    for {type, {active, total}} <- deltas, total > 0 do
      {[type: type], min(active / total, 1.0)}
    end
  end
end
