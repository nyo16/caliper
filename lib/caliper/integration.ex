defmodule Caliper.Integration do
  @moduledoc """
  The integration DSL.

  An integration is a module that declares, in one place, every metric a library
  exposes, how each is sourced from `:telemetry` or from polling, and what
  options it accepts.

      defmodule MyApp.Metrics.Ecto do
        use Caliper.Integration,
          name: :ecto,
          requires: Ecto,
          prefix: [:ecto]

        option :repos, required: true, doc: "Repo modules to instrument"
        option :duration_unit, default: :millisecond

        event [:my_app, :repo, :query] do
          tag :source, default: "none"
          tag :command, from: [:query, :command]

          counter :queries, doc: "Queries executed"

          histogram :query_duration,
            measure: :total_time,
            unit: {:native, :millisecond},
            doc: "Total query time"
        end

        poll every: :timer.seconds(5) do
          gauge :pool_checkouts,
            measure: {__MODULE__, :pool_checkouts, []},
            doc: "Connections checked out"
        end
      end

  ## What this replaces

  prom_ex's plugin API is a behaviour returning lists of `Telemetry.Metrics`
  structs wrapped in `Event.build/2` structs. Each metric repeats its own
  `tags:`, `tag_values:` closure and `reporter_options: [buckets: ...]`; the
  whole module is wrapped in `if Code.ensure_loaded?(Dep)` with a duplicate
  stub module in the `else` branch; and tag extraction is an anonymous function
  per metric that rebuilds a map on every event.

  Here:

    * `tag` is declared **once per event**, shared by every metric in the block,
      which is also the shape the runtime makes fastest (one extractor, one
      tuple, shared across metrics).
    * `from:` takes a key or a nested path and compiles to a direct map match —
      no closure.
    * `values:` declares a tag's domain. A metric whose tags are all enumerated
      is stored in a dense slab: the observe path becomes one `:counters.add/3`
      with an arithmetic index, and cardinality is bounded by construction.
    * `requires:` replaces the `Code.ensure_loaded?` wrapper with a checked
      declaration that produces one clear error at boot.
    * `option` declares and validates options instead of scattering
      `Keyword.fetch!/2` through the metric constructors.

  ## Declarations

  Inside `event`:

    * `tag key` / `tag key, opts` — `from:`, `default:`, `values:`, `fun:`
    * `keep fun` / `drop fun` — filter before any work is done
    * `counter name, opts`, `sum name, opts`, `gauge name, opts`,
      `histogram name, opts`

  Inside `poll opts`: the same metric declarations, each with
  `measure: {Module, :function, args}`.

  Metric options: `:doc`, `:unit`, `:measure`, `:tags`, `:buckets`, `:scale`,
  `:range`, `:max_series`, `:sinks`, `:monotonic`, `:sum_scale`.
  """

  @metric_kinds [:counter, :sum, :gauge, :histogram]

  defmacro __using__(opts) do
    quote bind_quoted: [opts: opts] do
      import Caliper.Integration

      @caliper_name Keyword.get(opts, :name, __MODULE__)
      @caliper_prefix Keyword.get(opts, :prefix, [])
      @caliper_requires List.wrap(Keyword.get(opts, :requires, []))
      @caliper_doc Keyword.get(opts, :doc, "")
      # Options the documentation generator uses to build this integration's
      # metric list. Needed only when an option is required.
      @caliper_doc_options Keyword.get(opts, :doc_options, [])

      Module.register_attribute(__MODULE__, :caliper_decls, accumulate: true)
      Module.register_attribute(__MODULE__, :caliper_options, accumulate: true)
      Module.register_attribute(__MODULE__, :caliper_metric_names, accumulate: true)

      @before_compile Caliper.Integration
    end
  end

  @doc """
  Declares an option the integration accepts.

  Options are validated once, at boot, with a single error listing everything
  that is wrong — rather than a `KeyError` from whichever metric constructor
  happened to run first.
  """
  defmacro option(name, opts \\ []) do
    quote do
      @caliper_options {unquote(name), unquote(opts)}
    end
  end

  @doc false
  def assert_module_body!(%Macro.Env{function: nil}, _kind), do: :ok

  def assert_module_body!(%Macro.Env{function: {fun, arity}, module: module}, kind) do
    raise ArgumentError, """
    #{kind}/2 was called inside #{inspect(module)}.#{fun}/#{arity}.

    Caliper's metric declarations are module-level macros: they are collected at
    compile time into __caliper_metrics__/1. They cannot run inside a function.

    If you meant to declare a metric, move the call into the module body, or
    into an `event`/`poll` block:

        poll every: 5_000 do
          #{kind} :my_metric, measure: {__MODULE__, :#{fun}, []}, doc: "..."
        end

    If you meant to *record* a value at runtime, use the Caliper API instead:

        Caliper.inc(MyApp.Metrics, :my_metric, tag: "value")
        Caliper.observe(MyApp.Metrics, :my_metric, value)
    """
  end

  @doc "Declares the metrics sourced from one `:telemetry` event."
  defmacro event(event_name, opts \\ [], do: block) do
    decls = decls(block)
    ctx = Macro.var(:caliper_ctx, nil)

    ast =
      quote do
        Caliper.Builder.event(unquote(event_name), unquote(opts), unquote(decls), unquote(ctx))
      end

    quote do
      @caliper_decls unquote(Macro.escape(ast))
    end
  end

  @doc """
  Declares metrics produced by polling.

  Each metric's `measure:` MFA returns either a number, or a list of
  `{tag_values, number}` for a metric with tags. The poller writes straight into
  storage; no `:telemetry` event is emitted or consumed.
  """
  defmacro poll(opts \\ [], do: block) do
    decls = decls(block)
    ctx = Macro.var(:caliper_ctx, nil)

    ast =
      quote do
        Caliper.Builder.poll(unquote(opts), unquote(decls), unquote(ctx))
      end

    quote do
      @caliper_decls unquote(Macro.escape(ast))
    end
  end

  for kind <- @metric_kinds do
    @doc """
    Declares a standalone `#{kind}` outside any block, for manual instrumentation.

    A literal name also generates an accessor on the reporter module, so
    `MyApp.Metrics.signups(plan: "pro")` is checked at compile time where a
    string- or atom-keyed registry lookup would fail at runtime.
    """
    defmacro unquote(kind)(name, opts \\ []) do
      kind = unquote(kind)
      Caliper.Integration.assert_module_body!(__CALLER__, kind)
      ctx = Macro.var(:caliper_ctx, nil)

      ast =
        quote do
          Caliper.Builder.manual(unquote(kind), unquote(name), unquote(opts), unquote(ctx))
        end

      record_name =
        if is_atom(name) and not is_nil(name) do
          quote do: @caliper_metric_names(unquote(name))
        end

      quote do
        @caliper_decls unquote(Macro.escape(ast))
        unquote(record_name)
      end
    end
  end

  @doc false
  defmacro __before_compile__(env) do
    opts_var = Macro.var(:opts, nil)
    ctx_var = Macro.var(:caliper_ctx, nil)
    decls = env.module |> Module.get_attribute(:caliper_decls, []) |> Enum.reverse()

    quote do
      @doc false
      def __caliper_info__ do
        %{
          name: @caliper_name,
          prefix: @caliper_prefix,
          requires: @caliper_requires,
          doc: @caliper_doc,
          doc_options: @caliper_doc_options,
          options: Enum.reverse(@caliper_options)
        }
      end

      @doc """
      Builds this integration's metrics from `opts`.

      Called once, at boot, by `Caliper.Reporter`.
      """
      def __caliper_metrics__(unquote(opts_var)) do
        unquote(opts_var) =
          Caliper.Integration.validate!(__MODULE__, unquote(opts_var), @caliper_options)

        unquote(ctx_var) = [
          prefix: Keyword.get(unquote(opts_var), :prefix, @caliper_prefix),
          group: @caliper_name
        ]

        _ = unquote(ctx_var)

        List.flatten([unquote_splicing(decls)])
      end
    end
  end

  # The accumulated declarations are spliced by `__before_compile__`; this
  # indirection keeps the quote above readable.
  defp decls(block) do
    block
    |> unwrap()
    |> Enum.map(fn
      {fun, _meta, args} when is_atom(fun) and is_list(args) ->
        quote do: {unquote(fun), [unquote_splicing(args)]}

      {fun, _meta, nil} when is_atom(fun) ->
        quote do: {unquote(fun), []}

      other ->
        raise ArgumentError,
              "a Caliper block may only contain declarations, got: #{Macro.to_string(other)}"
    end)
  end

  defp unwrap({:__block__, _, statements}), do: statements
  defp unwrap(nil), do: []
  defp unwrap(statement), do: [statement]

  @doc false
  def validate!(module, opts, schema) do
    schema = Enum.reverse(schema)

    missing =
      for {name, spec} <- schema,
          Keyword.get(spec, :required, false),
          not Keyword.has_key?(opts, name),
          do: name

    if missing != [] do
      raise ArgumentError,
            "#{inspect(module)} is missing required option(s) #{inspect(missing)}.\n" <>
              describe(schema)
    end

    Enum.reduce(schema, opts, fn {name, spec}, acc ->
      case Keyword.fetch(spec, :default) do
        {:ok, default} -> Keyword.put_new(acc, name, default)
        :error -> acc
      end
    end)
  end

  defp describe(schema) do
    "Accepted options:\n" <>
      Enum.map_join(schema, "\n", fn {name, spec} ->
        flag = if Keyword.get(spec, :required, false), do: "required", else: "optional"
        doc = Keyword.get(spec, :doc, "")
        "  * #{inspect(name)} (#{flag}) #{doc}"
      end)
  end

  @doc false
  def build(module, opts) do
    info = module.__caliper_info__()

    case Enum.reject(info.requires, &Code.ensure_loaded?/1) do
      [] ->
        module.__caliper_metrics__(opts) |> List.flatten()

      missing ->
        raise ArgumentError,
              "#{inspect(module)} requires #{inspect(missing)}, which #{plural(missing)} not available. " <>
                "Add #{plural_dep(missing)} to your dependencies or remove the integration."
    end
  end

  defp plural([_]), do: "is"
  defp plural(_), do: "are"
  defp plural_dep([_]), do: "it"
  defp plural_dep(_), do: "them"
end
