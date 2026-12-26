defmodule Caliper.Builder do
  @moduledoc """
  Interprets the declarations produced by the `Caliper.Integration` DSL.

  The DSL macros do not build metrics directly. They rewrite each call in a
  block into a data tuple whose arguments remain ordinary expressions, so a
  declaration can depend on runtime options:

      event [opts[:otp_app], :repo, :query] do
        tag :source, default: "none"
        counter :queries, doc: "Queries executed"
      end

  becomes a list of `{:tag, [...]}` / `{:counter, [...]}` tuples evaluated when
  the integration is built with its options. That is what lets the DSL stay
  fully declarative while still handling prom_ex's hard cases — per-endpoint
  event prefixes, per-repo names — without a `tag_values` closure anywhere.
  """

  alias Caliper.Metric
  alias Caliper.Tags

  @kinds [:counter, :sum, :gauge, :histogram]

  @doc """
  Builds the metrics declared by one `event` block.

  Tags declared in the block apply to *every* metric in it. That is not just
  ergonomics: metrics sharing a tag spec also share one extractor at runtime, so
  the shape the DSL encourages is exactly the shape that is fastest.
  """
  @spec event([atom()], keyword(), [tuple()], keyword()) :: [Metric.t()]
  def event(event_name, opts, decls, ctx) do
    {tags, keep, metric_decls} = split(decls)
    {tag_keys, tag_specs, domains} = Tags.normalize(tags)

    group = Keyword.get(opts, :group, Keyword.get(ctx, :group, :default))
    prefix = Keyword.get(opts, :prefix, Keyword.get(ctx, :prefix, []))

    Enum.map(metric_decls, fn {kind, [name | rest]} ->
      mopts = List.first(rest, [])

      {local_tags, mopts} = Keyword.pop(mopts, :tags, [])
      {lk, ls, ld} = Tags.normalize(local_tags)

      build_metric(kind, name, mopts,
        prefix: prefix,
        group: group,
        event: event_name,
        tags: tag_keys ++ lk,
        tag_specs: tag_specs ++ ls,
        domains: Map.merge(domains, ld),
        keep: keep
      )
    end)
  end

  @doc """
  Builds the metrics declared by a `poll` block.

  Polled metrics never travel through `:telemetry`. prom_ex (and
  `telemetry_poller`) emit an event that a handler then converts back into a
  write; Caliper's poller writes straight into the slab, which removes an event
  dispatch, a measurement map and a metadata map per poll per metric.
  """
  @spec poll(keyword(), [tuple()], keyword()) :: [Metric.t()]
  def poll(opts, decls, ctx) do
    {tags, _keep, metric_decls} = split(decls)
    {tag_keys, tag_specs, domains} = Tags.normalize(tags)

    every = Keyword.get(opts, :every, 5_000)
    group = Keyword.get(opts, :group, Keyword.get(ctx, :group, :default))
    prefix = Keyword.get(opts, :prefix, Keyword.get(ctx, :prefix, []))

    Enum.map(metric_decls, fn {kind, [name | rest]} ->
      mopts = List.first(rest, [])
      {measure, mopts} = Keyword.pop(mopts, :measure)
      {local_tags, mopts} = Keyword.pop(mopts, :tags, [])
      {lk, ls, ld} = Tags.normalize(local_tags)

      measure ||
        raise ArgumentError,
              "poll metric #{inspect(name)} must declare measure: {Module, :function, args}"

      kind
      |> build_metric(name, mopts,
        prefix: prefix,
        group: group,
        event: nil,
        tags: tag_keys ++ lk,
        tag_specs: tag_specs ++ ls,
        domains: Map.merge(domains, ld),
        keep: nil
      )
      |> Map.merge(%{poll: measure, poll_every: every})
    end)
  end

  @doc "Builds a standalone metric declared outside any block (manual instrumentation)."
  @spec manual(atom(), atom(), keyword(), keyword()) :: Metric.t()
  def manual(kind, name, opts, ctx) do
    {local_tags, opts} = Keyword.pop(opts, :tags, [])
    {tag_keys, tag_specs, domains} = Tags.normalize(local_tags)

    build_metric(kind, name, opts,
      prefix: Keyword.get(ctx, :prefix, []),
      group: Keyword.get(ctx, :group, :default),
      event: Keyword.get(opts, :event),
      tags: tag_keys,
      tag_specs: tag_specs,
      domains: domains,
      keep: nil
    )
  end

  defp split(decls) do
    Enum.reduce(decls, {[], nil, []}, fn
      {:tag, [key]}, {tags, keep, metrics} ->
        {tags ++ [key], keep, metrics}

      {:tag, [key, opts]}, {tags, keep, metrics} ->
        {tags ++ [{key, opts}], keep, metrics}

      {:keep, [fun]}, {tags, _keep, metrics} ->
        {tags, fun, metrics}

      {:drop, [fun]}, {tags, _keep, metrics} ->
        {tags, fn md -> not fun.(md) end, metrics}

      {kind, args}, {tags, keep, metrics} when kind in @kinds ->
        {tags, keep, metrics ++ [{kind, args}]}

      other, _acc ->
        raise ArgumentError, "unexpected declaration in Caliper block: #{inspect(other)}"
    end)
  end

  defp build_metric(kind, name, opts, ctx) do
    # Not `List.wrap/1`: its spec widens to `maybe_improper_list()`, which no
    # longer matches the `[atom()]` the struct declares.
    name = if is_list(name), do: name, else: [name]
    unit = Keyword.get(opts, :unit, default_unit(kind))

    %Metric{
      name: name,
      kind: kind,
      doc: Keyword.get(opts, :doc, ""),
      group: Keyword.fetch!(ctx, :group),
      unit: unit,
      sum_scale: Keyword.get(opts, :sum_scale, default_sum_scale(kind, unit)),
      tags: Keyword.fetch!(ctx, :tags),
      tag_domains: Keyword.fetch!(ctx, :domains),
      tag_source: Keyword.fetch!(ctx, :tag_specs),
      event: Keyword.get(opts, :event, Keyword.fetch!(ctx, :event)),
      measure: Keyword.get(opts, :measure),
      keep: Keyword.get(opts, :keep, Keyword.fetch!(ctx, :keep)),
      monotonic: Keyword.get(opts, :monotonic, kind != :gauge),
      max_series: Keyword.get(opts, :max_series, 10_000),
      sinks: Keyword.get(opts, :sinks, :all)
    }
    |> Metric.compile(
      prefix: Keyword.fetch!(ctx, :prefix),
      # Raw bucket options travel as compile input, not as a half-built
      # `:hist` field: `Metric.t()` declares that field as a compiled
      # `Histogram.scheme()`, and smuggling a keyword list through it makes
      # every struct between here and `compile/2` a lie about its own type.
      hist: if(kind == :histogram, do: Keyword.take(opts, [:buckets, :scale, :range]), else: [])
    )
  end

  defp default_unit(_kind), do: :unit

  # Durations arrive as native-time integers and stay integers all the way to
  # export, so no scaling is needed. Anything that can carry a float is stored
  # as fixed point with microsecond resolution of the base unit, because
  # `:atomics`/`:counters` are integer-only and silently rounding (what peep
  # does) turns a distribution of sub-unit values into a sum of zero.
  defp default_sum_scale(_kind, {:native, _}), do: 1
  defp default_sum_scale(_kind, unit) when unit in [:byte, :count, :unit], do: 1
  defp default_sum_scale(_kind, _unit), do: 1_000_000
end
