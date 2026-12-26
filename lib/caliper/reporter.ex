defmodule Caliper.Reporter do
  @moduledoc """
  Supervises one reporter: storage, the `:telemetry` attachment, pollers, sinks.

  `:rest_for_one`, because everything downstream of the registrar holds
  references into the storage it owns. If the registrar restarts, the ETS tables
  and slabs are new, so handlers and sinks must be rebuilt rather than left
  pointing at freed memory.
  """

  use Supervisor

  alias Caliper.Integration
  alias Caliper.Metric
  alias Caliper.Sink

  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    # `Module.concat/2`, not `safe_concat/2`: the derived process name has
    # never existed as an atom before the first boot, so `safe_concat/2` would
    # raise. The input is a reporter module from the supervision tree — one
    # atom per reporter, created once at boot, never from user data.
    # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
    Supervisor.start_link(__MODULE__, opts, name: Module.concat(name, Supervisor))
  end

  @impl true
  def init(opts) do
    reporter = Keyword.fetch!(opts, :reporter)
    name = Keyword.fetch!(opts, :name)

    metrics = build_metrics(reporter, opts)
    sinks = sinks(reporter, opts)

    Enum.each(sinks, fn {module, _} -> ensure_sink!(module) end)
    :ok = Sink.check!(sinks, metrics)

    children =
      [
        {Caliper.Registrar,
         name: name,
         metrics: metrics,
         global_tags: Keyword.get(opts, :global_tags, []),
         resource: resource(reporter, opts)},
        {Caliper.Reporter.Attach, name: name, metrics: metrics}
      ] ++ pollers(name, metrics) ++ sink_children(reporter, sinks)

    Supervisor.init(children, strategy: :rest_for_one)
  end

  @doc false
  def build_metrics(reporter, opts) do
    own = reporter.__caliper_metrics__(opts)

    from_integrations =
      Enum.flat_map(reporter.__caliper_integrations__(), fn {module, int_opts} ->
        info = module.__caliper_info__()

        int_opts =
          int_opts
          |> Keyword.put_new(:otp_app, reporter.__caliper_otp_app__())
          |> Keyword.put_new(:prefix, reporter.__caliper_prefix__() ++ info.prefix)

        Integration.build(module, int_opts)
      end)

    dropped = MapSet.new(Keyword.get(opts, :drop_groups, []))

    (own ++ from_integrations)
    |> Enum.reject(&MapSet.member?(dropped, &1.group))
    |> dedupe!()
    |> Enum.with_index()
    |> Enum.map(fn {%Metric{} = metric, id} -> %Metric{metric | id: id} end)
  end

  defp dedupe!(metrics) do
    metrics
    |> Enum.group_by(& &1.prom_name)
    |> Enum.each(fn {prom_name, group} ->
      kinds = group |> Enum.map(& &1.prom_kind) |> Enum.uniq()

      if length(kinds) > 1 do
        raise ArgumentError,
              "metric name #{prom_name} is declared with conflicting Prometheus types " <>
                "#{inspect(kinds)}. A single scrape may not contain two # TYPE lines for one name."
      end
    end)

    Enum.uniq_by(metrics, &{&1.name, &1.event, &1.tags})
  end

  defp sinks(reporter, opts) do
    case Keyword.get(opts, :sinks) do
      nil -> reporter.__caliper_sinks__()
      sinks -> sinks
    end
  end

  # `function_exported?/3` answers for *loaded* modules only, and a sink is
  # named nowhere but inside an attribute, so under `mix run`/`iex -S mix`
  # nothing has loaded it by the time this runs. Without the explicit load the
  # sink is silently dropped on a cold boot and no endpoint ever listens.
  defp sink_children(reporter, sinks) do
    sinks
    |> Enum.map(fn {module, sink_opts} ->
      ensure_sink!(module)

      if function_exported?(module, :child_spec, 2) do
        module.child_spec(reporter, sink_opts)
      else
        :ignore
      end
    end)
    |> Enum.reject(&(&1 == :ignore))
  end

  defp ensure_sink!(module) do
    case Code.ensure_loaded(module) do
      {:module, ^module} ->
        unless function_exported?(module, :name, 0) do
          raise ArgumentError,
                "#{inspect(module)} is declared as a sink but does not implement " <>
                  "the Caliper.Sink behaviour (no name/0)."
        end

        :ok

      {:error, reason} ->
        raise ArgumentError,
              "sink #{inspect(module)} could not be loaded (#{inspect(reason)}). " <>
                "Check the module name and that its optional dependency is installed."
    end
  end

  defp pollers(name, metrics) do
    metrics
    |> Enum.filter(& &1.poll)
    |> Enum.group_by(& &1.poll_every)
    |> Enum.map(fn {interval, group} ->
      Supervisor.child_spec(
        {
          Caliper.Poller,
          # One atom per distinct poll interval, at boot. See `start_link/1`.
          # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
          name: Module.concat([name, Poller, "I#{interval}"]),
          reporter: name,
          interval: interval,
          metrics: group
        },
        id: {Caliper.Poller, interval}
      )
    end)
  end

  defp resource(reporter, opts) do
    otp_app = reporter.__caliper_otp_app__()

    default = %{
      "service.name" => to_string(otp_app || reporter),
      "service.version" => version(otp_app),
      "telemetry.sdk.name" => "caliper",
      "telemetry.sdk.language" => "erlang"
    }

    Map.merge(default, Map.new(Keyword.get(opts, :resource, %{})))
  end

  defp version(nil), do: "0.0.0"

  defp version(otp_app) do
    case :application.get_key(otp_app, :vsn) do
      {:ok, vsn} -> List.to_string(vsn)
      _ -> "0.0.0"
    end
  end

  defmodule Attach do
    @moduledoc false
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

    @impl true
    def init(opts) do
      name = Keyword.fetch!(opts, :name)
      Process.flag(:trap_exit, true)
      :ok = Caliper.Handler.attach(name, Keyword.fetch!(opts, :metrics))
      {:ok, name}
    end

    @impl true
    def terminate(_reason, name) do
      Caliper.Handler.detach(name)
      :ok
    end
  end
end
