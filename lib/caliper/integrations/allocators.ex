defmodule Caliper.Integrations.Allocators do
  @moduledoc """
  Memory allocator carrier utilization — the "RSS is 8 GB but `:erlang.memory/0`
  says 2 GB" diagnosis.

  The BEAM allocates in *carriers* and sub-allocates *blocks* out of them. When
  a long-lived block pins an otherwise-empty carrier, the carrier cannot be
  returned to the OS and resident memory stays high while `:erlang.memory/0`
  reports only the blocks. Utilization below roughly 0.5 with a large carrier
  size is the signature; it is most common on `binary_alloc` in a service that
  handles large payloads.

  Today this diagnosis requires attaching `recon` to a production node by hand.
  `recon_alloc` is the reference implementation of the arithmetic below.

  ## Cost

  `:erlang.system_info({:allocator, _})` collects from **every scheduler's
  instance** of the allocator, so it is materially more expensive than the BIFs
  the Beam integration uses. The default poll interval is 60 seconds for that
  reason; do not lower it to match your other metrics.

  ## Options

    * `:poll_rate` — default 60 000 ms. Deliberately slow.
    * `:allocators` — which to sample. Defaults to the four that matter in
      practice: `binary_alloc`, `eheap_alloc`, `ets_alloc`, `driver_alloc`.
  """

  use Caliper.Integration, name: :allocators, prefix: [:beam, :allocator]

  @default_allocators [:binary_alloc, :eheap_alloc, :ets_alloc, :driver_alloc]

  option(:poll_rate, default: 60_000, doc: "Poll interval in milliseconds. Deliberately slow.")
  option(:allocators, default: @default_allocators, doc: "Allocators to sample.")

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:utilization_ratio,
      measure: {__MODULE__, :utilization, [opts]},
      unit: :ratio,
      tags: [allocator: @default_allocators],
      doc: "Block bytes divided by carrier bytes. Sustained values below 0.5 mean fragmentation."
    )

    gauge(:carrier_bytes,
      measure: {__MODULE__, :carriers, [opts]},
      unit: :byte,
      tags: [allocator: @default_allocators],
      doc: "Bytes held in multiblock carriers, whether or not the blocks inside are live."
    )

    gauge(:block_bytes,
      measure: {__MODULE__, :blocks, [opts]},
      unit: :byte,
      tags: [allocator: @default_allocators],
      doc: "Bytes actually allocated in blocks."
    )
  end

  # ---------------------------------------------------------------------------

  @doc false
  def utilization(opts) do
    for {allocator, blocks, carriers} <- sample(opts), carriers > 0 do
      {[allocator: allocator], blocks / carriers}
    end
  end

  @doc false
  def blocks(opts), do: for({a, b, _c} <- sample(opts), do: {[allocator: a], b})

  @doc false
  def carriers(opts), do: for({a, _b, c} <- sample(opts), do: {[allocator: a], c})

  defp sample(opts) do
    for allocator <- Keyword.fetch!(opts, :allocators),
        instances = instances(allocator),
        instances != [] do
      {blocks, carriers} =
        Enum.reduce(instances, {0, 0}, fn instance, {b, c} ->
          {b + block_bytes(instance), c + mbcs(instance, :carriers_size)}
        end)

      {allocator, blocks, carriers}
    end
  end

  defp instances(allocator) do
    case :erlang.system_info({:allocator, allocator}) do
      # `false` means the allocator is disabled (`+MBe false`), `:undefined`
      # that it does not exist on this build.
      list when is_list(list) -> for {_type, _instance, props} <- list, do: props
      _ -> []
    end
  rescue
    _ -> []
  end

  # Multiblock carrier stats live under `:mbcs`, and on builds with the shared
  # carrier pool also under `:mbcs_pool`. Summing both is what `recon_alloc`
  # does; a missing section contributes zero.
  defp mbcs(props, key) do
    Enum.reduce([:mbcs, :mbcs_pool], 0, fn section, acc ->
      acc + value(section(props, section), key)
    end)
  end

  # OTP 26+ nests per-type block stats under `:blocks`:
  #
  #     {:blocks, [binary_alloc: [{:count, 12, 91, 91}, {:size, 26640, …}]]}
  #
  # Older releases exposed a flat `{:blocks_size, current, max, max}`. Both are
  # handled so the integration does not silently report zero on either.
  defp block_bytes(props) do
    Enum.reduce([:mbcs, :mbcs_pool], 0, fn name, acc ->
      section = section(props, name)

      acc +
        case List.keyfind(section || [], :blocks, 0) do
          {:blocks, per_type} when is_list(per_type) ->
            Enum.reduce(per_type, 0, fn {_type, stats}, sum -> sum + value(stats, :size) end)

          _ ->
            value(section, :blocks_size)
        end
    end)
  end

  defp section(props, name) do
    case List.keyfind(props, name, 0) do
      {^name, section} -> section
      _ -> nil
    end
  end

  defp value(nil, _key), do: 0

  defp value(section, key) do
    case List.keyfind(section, key, 0) do
      {^key, current, _max, _} when is_integer(current) -> current
      {^key, current} when is_integer(current) -> current
      _ -> 0
    end
  end
end
