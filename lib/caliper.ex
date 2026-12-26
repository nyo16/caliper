defmodule Caliper do
  @moduledoc """
  Fast, declarative metrics for the BEAM. One storage, many sinks.

  ## Defining a reporter

      defmodule MyApp.Metrics do
        use Caliper, otp_app: :my_app

        integration Caliper.Integrations.Beam
        integration Caliper.Integrations.Plug, router: MyAppWeb.Router

        sink Caliper.Sink.Prometheus, port: 9568
        sink Caliper.Sink.OTLP, endpoint: "http://localhost:4318", temporality: :delta

        counter :signups,
          doc: "Completed signups",
          tags: [plan: ~w(free pro enterprise)]
      end

  Add it to your supervision tree and that is the whole setup:

      children = [MyApp.Metrics, MyAppWeb.Endpoint]

  ## Recording

  Three call shapes, in increasing order of speed:

      # 1. By name. Resolves the metric and builds the tag tuple per call.
      Caliper.inc(MyApp.Metrics, :signups, plan: "pro")

      # 2. Generated accessor. Same cost, but a typo is a compile error.
      MyApp.Metrics.signups(plan: "pro") |> Caliper.inc()

      # 3. Hoisted handle. Resolve once, keep it in process state, then every
      #    record is a single NIF call with no lookup at all.
      handle = MyApp.Metrics.signups(plan: "pro")
      Caliper.inc(handle)

  Shape 3 is what Go's `client_golang` and Rust's `metrics-rs` both tell you to
  do, and what neither makes convenient. Shape 2 costs the same as shape 3 when
  every tag of the metric declares a `values:` domain, because the series index
  is then computed arithmetically instead of looked up.

  Most metrics never use any of these: they are declared against a `:telemetry`
  event in an integration and recorded by `Caliper.Handler`.

  ## Design

  See `guides/design.md`. The short version:

    * measurements are stored raw, as integers, in `:counters`/`:atomics`;
      unit conversion happens at export, so no closure and no boxed float is
      ever allocated on the observe path;
    * distributions are base-2 exponential histograms in a fixed dense array,
      which exports losslessly to OTLP and by prefix-sum to Prometheus;
    * one `:telemetry` handler per event, with `:telemetry.persist/0`;
    * every sink reads the same storage; adding a sink costs nothing per event.
  """

  alias Caliper.Handle
  alias Caliper.Metric
  alias Caliper.Plan
  alias Caliper.Store

  @overflow "__other__"

  @doc """
  The tag value that out-of-domain and over-cap series fold into.

  OpenTelemetry's cardinality-limit semantics: once a metric hits `:max_series`,
  further label combinations are *merged* rather than dropped, so the metric's
  total stays correct even when the breakdown is lost.
  """
  @spec overflow_value() :: String.t()
  def overflow_value, do: @overflow

  # ---------------------------------------------------------------------------
  # Recording
  # ---------------------------------------------------------------------------

  @doc "Increments a counter or sum by `n`."
  @spec inc(Handle.t() | module(), number() | [atom()], keyword() | number()) :: :ok
  def inc(handle_or_reporter, name_or_n \\ 1, tags_or_n \\ [])

  def inc(%Handle{} = handle, n, _) when is_number(n), do: Handle.record(handle, n)

  def inc(reporter, name, tags) when is_atom(reporter) and is_list(tags) do
    record(reporter, name, 1, tags)
  end

  @doc "Records one observation of a histogram, or adds to a sum."
  @spec observe(Handle.t() | module(), number() | [atom()], number() | keyword(), keyword()) ::
          :ok
  def observe(target, a, b \\ [], c \\ [])

  def observe(%Handle{} = handle, value, _, _) when is_number(value),
    do: Handle.record(handle, value)

  def observe(reporter, name, value, tags) when is_atom(reporter) and is_number(value),
    do: record(reporter, name, value, tags)

  @doc "Sets a gauge."
  @spec set(Handle.t() | module(), number() | [atom()], number() | keyword(), keyword()) :: :ok
  def set(target, a, b \\ [], c \\ [])
  def set(%Handle{} = handle, value, _, _) when is_number(value), do: Handle.record(handle, value)

  def set(reporter, name, value, tags) when is_atom(reporter) and is_number(value),
    do: record(reporter, name, value, tags)

  defp record(reporter, name, value, tags) do
    plan = Plan.fetch!(reporter)
    metric = Plan.by_name(plan, name)
    Store.observe(plan, metric, tag_tuple(metric, tags), value)
  end

  @doc """
  Resolves a hoistable handle.

  Keep it in process state, a module attribute's worth of setup, or a `Plug`
  assign. Recording through a handle skips metric lookup and tag-tuple
  construction entirely.
  """
  @spec handle(module(), [atom()] | atom(), keyword()) :: Handle.t()
  def handle(reporter, name, tags \\ []) do
    plan = Plan.fetch!(reporter)
    metric = Plan.by_name(plan, name)
    Handle.new(plan, metric, tag_tuple(metric, tags))
  end

  defp tag_tuple(%Metric{tags: []}, _tags), do: {}

  defp tag_tuple(%Metric{tags: keys}, tags) do
    keys |> Enum.map(&Keyword.get(tags, &1, "")) |> List.to_tuple()
  end

  # ---------------------------------------------------------------------------
  # Reading
  # ---------------------------------------------------------------------------

  @doc "Renders the Prometheus text exposition for a reporter."
  @spec scrape(module()) :: iodata()
  def scrape(reporter),
    do: reporter |> Caliper.Snapshot.take(sink: :prometheus) |> Caliper.Sink.Prometheus.render()

  @doc "Takes a raw snapshot. Useful in tests and for custom sinks."
  @spec snapshot(module(), keyword()) :: Caliper.Snapshot.t()
  def snapshot(reporter, opts \\ []), do: Caliper.Snapshot.take(reporter, opts)

  @doc "Live series count per metric, for cardinality debugging."
  @spec series_counts(module()) :: %{optional(String.t()) => non_neg_integer()}
  def series_counts(reporter) do
    plan = Plan.fetch!(reporter)
    counts = Caliper.Registrar.series_counts(reporter)
    Map.new(counts, fn {id, n} -> {Plan.metric(plan, id).prom_name, n} end)
  end

  # ---------------------------------------------------------------------------
  # use Caliper
  # ---------------------------------------------------------------------------

  defmacro __using__(opts) do
    quote bind_quoted: [opts: opts] do
      import Caliper, only: [integration: 1, integration: 2, sink: 1, sink: 2]

      import Caliper.Integration,
        only: [
          counter: 1,
          counter: 2,
          sum: 1,
          sum: 2,
          gauge: 1,
          gauge: 2,
          histogram: 1,
          histogram: 2
        ]

      @caliper_otp_app Keyword.get(opts, :otp_app)
      @caliper_prefix Keyword.get(opts, :prefix, List.wrap(@caliper_otp_app))
      @caliper_name __MODULE__

      Module.register_attribute(__MODULE__, :caliper_decls, accumulate: true)
      Module.register_attribute(__MODULE__, :caliper_integrations, accumulate: true)
      Module.register_attribute(__MODULE__, :caliper_sinks, accumulate: true)
      Module.register_attribute(__MODULE__, :caliper_metric_names, accumulate: true)

      @before_compile Caliper
    end
  end

  @doc "Adds an integration to a reporter."
  defmacro integration(module, opts \\ []) do
    quote do
      @caliper_integrations {unquote(module), unquote(opts)}
    end
  end

  @doc "Adds a sink to a reporter. Sinks read the same storage; order is irrelevant."
  defmacro sink(module, opts \\ []) do
    quote do
      @caliper_sinks {unquote(module), unquote(opts)}
    end
  end

  @doc false
  defmacro __before_compile__(env) do
    decls = env.module |> Module.get_attribute(:caliper_decls, []) |> Enum.reverse()
    ctx_var = Macro.var(:caliper_ctx, nil)
    opts_var = Macro.var(:opts, nil)

    accessors =
      for metric <- Module.get_attribute(env.module, :caliper_metric_names, []) do
        quote do
          def unquote(metric)(tags \\ []), do: Caliper.handle(__MODULE__, unquote(metric), tags)
        end
      end

    quote do
      @doc false
      def __caliper_metrics__(unquote(opts_var) \\ []) do
        _ = unquote(opts_var)

        unquote(ctx_var) = [prefix: @caliper_prefix, group: :app]
        _ = unquote(ctx_var)

        List.flatten([unquote_splicing(decls)])
      end

      @doc false
      def __caliper_integrations__, do: Enum.reverse(@caliper_integrations)

      @doc false
      def __caliper_sinks__, do: Enum.reverse(@caliper_sinks)

      @doc false
      def __caliper_otp_app__, do: @caliper_otp_app

      @doc false
      def __caliper_prefix__, do: @caliper_prefix

      def child_spec(opts) do
        %{
          id: __MODULE__,
          start: {__MODULE__, :start_link, [opts]},
          type: :supervisor
        }
      end

      def start_link(opts \\ []) do
        opts
        |> Keyword.put(:name, __MODULE__)
        |> Keyword.put(:reporter, __MODULE__)
        |> Caliper.Reporter.start_link()
      end

      unquote_splicing(accessors)

      @doc "Prometheus text exposition for this reporter."
      def scrape, do: Caliper.scrape(__MODULE__)
    end
  end
end
