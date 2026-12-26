defmodule Caliper.Integrations.System do
  @moduledoc """
  Host-level CPU, load, memory and disk, via OTP's `:os_mon`.

  Opt-in, and deliberately so. prom_ex has had "Operating System" on its
  backlog since the beginning and never shipped it, which is defensible: the
  numbers `:os_mon` reports are frequently wrong in a container, and its
  helpers shell out to port programs.

  Enable it when the BEAM owns the host — a bare-metal or VM deployment where
  "is the machine out of memory" is a question your BEAM metrics cannot answer.
  In Kubernetes, prefer cAdvisor or the kubelet: `system_total_memory` is the
  **host's**, not the cgroup limit, and disk capacity includes every overlay
  and tmpfs mount.

  ## Setup

  `:os_mon` is an OTP application, not a Hex package:

      def application do
        [extra_applications: [:logger, :os_mon]]
      end

  Recommended configuration, because `memsup` otherwise walks the entire
  process list on every check looking for the worst offender:

      config :os_mon, memsup_system_only: true

  ## Known traps, all documented upstream

    * `:cpu_sup.util/0` returns garbage on its **first** call (CPU time since
      boot) and the baseline is per **calling process**. The poller owns the
      call and returns `:skip` on the first sample.
    * `util/0` is implemented on Linux, Solaris, FreeBSD and OpenBSD only.
      **macOS returns 0.** Load averages work more widely.
    * `:disksup` re-checks every **30 minutes** by default, so polling it
      faster returns the same stale numbers. This integration reads
      `get_disk_info/0` (OTP 26+), which fetches immediately, and defaults to a
      5-minute interval because it shells out to `df`.
    * `get_system_memory_data/0` is explicitly more expensive than
      `get_memory_data/0`, and its tag list may gain entries without notice —
      only the documented tags are exported.

  ## Options

    * `:poll_rate` — CPU/load/memory interval, default 10 000 ms.
    * `:disk_poll_rate` — disk interval, default 300 000 ms.
    * `:disks` — mount points to export. Default `:all`; set an explicit list
      on a host with many mounts.
  """

  use Caliper.Integration, name: :system, prefix: [:system]

  # `:os_mon` is an OTP application the host app opts into with
  # `extra_applications: [:os_mon]`. Caliper must not force it on every
  # consumer, so these modules are legitimately absent at compile time.
  @compile {:no_warn_undefined, [:cpu_sup, :memsup, :disksup]}

  @memory_tags [
    :total_memory,
    :available_memory,
    :free_memory,
    :system_total_memory,
    :buffered_memory,
    :cached_memory,
    :total_swap,
    :free_swap
  ]

  option(:poll_rate, default: 10_000, doc: "CPU, load and memory interval in milliseconds.")
  option(:disk_poll_rate, default: 300_000, doc: "Disk interval in milliseconds.")
  option(:disks, default: :all, doc: "Mount points to export, or :all.")

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:cpu_utilization_ratio,
      measure: {__MODULE__, :cpu_utilization, []},
      unit: :ratio,
      doc: "Host CPU busy fraction since the previous poll. Always 0 on macOS."
    )

    gauge(:load_average,
      measure: {__MODULE__, :load_average, []},
      tags: [window: ["1", "5", "15"]],
      doc: "Host run-queue load average, normalised from os_mon's fixed-point form."
    )

    gauge(:memory_bytes,
      measure: {__MODULE__, :memory, []},
      unit: :byte,
      tags: [kind: @memory_tags],
      doc: "Host memory by category, as reported by os_mon."
    )
  end

  poll every: Keyword.fetch!(opts, :disk_poll_rate) do
    gauge(:disk_total_bytes,
      measure: {__MODULE__, :disk_total, [opts]},
      unit: :byte,
      tags: [:mount],
      max_series: 50,
      doc: "Total size of each mounted filesystem."
    )

    gauge(:disk_used_ratio,
      measure: {__MODULE__, :disk_used, [opts]},
      unit: :ratio,
      tags: [:mount],
      max_series: 50,
      doc: "Used fraction of each mounted filesystem."
    )
  end

  # ---------------------------------------------------------------------------

  @doc false
  def cpu_utilization do
    if function_exported?(:cpu_sup, :util, 0) do
      case :cpu_sup.util() do
        # The first call measures since boot; discard it so the first exported
        # sample is a real interval rather than an all-time average.
        value when is_number(value) -> first_call_guard(value / 100)
        _ -> :skip
      end
    else
      :skip
    end
  rescue
    _ -> :skip
  end

  defp first_call_guard(value) do
    case :persistent_term.get({__MODULE__, :cpu_primed}, false) do
      true ->
        value

      false ->
        :persistent_term.put({__MODULE__, :cpu_primed}, true)
        :skip
    end
  end

  @doc false
  def load_average do
    # os_mon reports load as an integer scaled by 256.
    [{"1", :avg1}, {"5", :avg5}, {"15", :avg15}]
    |> Enum.flat_map(fn {window, fun} ->
      case apply(:cpu_sup, fun, []) do
        n when is_integer(n) -> [{[window: window], n / 256}]
        _ -> []
      end
    end)
  rescue
    _ -> :skip
  end

  @doc false
  def memory do
    data = :memsup.get_system_memory_data()

    for tag <- @memory_tags, {^tag, bytes} <- data, do: {[kind: tag], bytes}
  rescue
    _ -> :skip
  end

  @doc false
  def disk_total(opts), do: disks(opts, fn {_mount, total_kib, _used} -> total_kib * 1024 end)

  @doc false
  def disk_used(opts), do: disks(opts, fn {_mount, _total, used_ratio} -> used_ratio end)

  defp disks(opts, fun) do
    entries =
      if function_exported?(:disksup, :get_disk_info, 0) do
        for {id, total_kib, available_kib, capacity} <- :disksup.get_disk_info(),
            total_kib > 0,
            do: {to_string(id), total_kib, used_ratio(capacity, total_kib, available_kib)}
      else
        for {id, total_kib, capacity} <- :disksup.get_disk_data(),
            total_kib > 0,
            do: {to_string(id), total_kib, capacity / 100}
      end

    allowed = Keyword.fetch!(opts, :disks)

    for {mount, _, _} = entry <- entries, allowed == :all or mount in allowed do
      {[mount: mount], fun.(entry)}
    end
  rescue
    _ -> :skip
  end

  # `capacity` is an integer percentage; the available/total ratio is finer.
  defp used_ratio(_capacity, total, available) when total > 0, do: (total - available) / total
  defp used_ratio(capacity, _total, _available), do: capacity / 100
end
