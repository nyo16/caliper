defmodule Demo.Application do
  @moduledoc """
  Starts the reporter, then the synthetic workload.

  `:rest_for_one`, for the same reason `Caliper.Reporter` uses it: the workload
  processes hoist `Caliper.Handle` structs into their state at `init/1`, and a
  handle points straight at the storage the registrar owns. If the reporter is
  restarted its slabs are new, so anything holding a handle must be restarted
  too.
  """

  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    children = [
      {Demo.Metrics, reporter_opts()},
      Demo.Workload.Http,
      Demo.Workload.Jobs,
      Demo.Workload.Cache,
      Demo.Workload.Upstream,
      Demo.Workload.LLM
    ]

    Logger.info("caliper demo: Prometheus exposition on http://localhost:9568/metrics")
    Logger.info("caliper demo: push sinks #{inspect(Enum.map(push_sinks(), &elem(&1, 0)))}")

    Supervisor.start_link(children, strategy: :rest_for_one, name: Demo.Supervisor)
  end

  # `Demo.Metrics` declares the sinks. Passing `:sinks` here overrides that
  # declaration, which is how the demo stays runnable without the docker stack
  # (and against a Caliper checkout where a sink is not present).
  #
  # Every push sink reads the same storage, so running four of them costs four
  # periodic reads and no extra work on the observe path. That is the whole
  # point of the sink contract, and the demo is where it is visible.
  defp reporter_opts do
    [sinks: [{Caliper.Sink.Prometheus, port: 9568} | push_sinks()]]
  end

  defp push_sinks do
    Enum.filter(
      [
        # `resource:` is what makes the three transports distinguishable at
        # the collector. Without it all three send byte-identical series, so
        # one silently failing looks exactly like one that works — the other
        # two keep filling the same series. That is the single thing this
        # stack exists to show.
        {Caliper.Sink.OTLP,
         [
           endpoint: "http://localhost:4318",
           export_interval: 5_000,
           temporality: :cumulative,
           resource: %{"caliper.transport" => "otlp_http"}
         ]},
        {Caliper.Sink.Kafka,
         [
           endpoints: [{"localhost", 29_092}],
           topic: "otlp_metrics",
           export_interval: 5_000,
           temporality: :cumulative,
           resource: %{"caliper.transport" => "kafka"}
         ]},
        {Caliper.Sink.PubSub,
         [
           project_id: "caliper-demo",
           topic: "caliper-metrics",
           export_interval: 5_000,
           temporality: :cumulative,
           resource: %{"caliper.transport" => "pubsub"}
         ]}
      ],
      fn {module, _opts} -> enabled?(module) end
    )
  end

  # OTLP is on unless switched off; Kafka and Pub/Sub are off unless switched
  # on. The asymmetry is deliberate.
  #
  # A collector that is not listening costs one failed HTTP request per
  # interval, which the sink collapses into a single log line. A broker that
  # is not listening costs the same at the sink, but `brod` also supervises
  # its own client, which crash-restarts on a 10s cycle for as long as the
  # broker is missing. That is upstream behaviour and correct for an
  # application that needs Kafka; it is just noise for a demo that someone
  # ran to look at a dashboard.
  #
  #     KAFKA=1 PUBSUB=1 mix run --no-halt   # with docker/ up
  #     OTLP=0 mix run --no-halt             # no stack at all
  @default_on [Caliper.Sink.OTLP]

  defp enabled?(module) do
    flag = module |> Module.split() |> List.last() |> String.upcase()
    switch = "--no-" <> String.downcase(flag)
    on_by_default? = module in @default_on

    cond do
      not Code.ensure_loaded?(module) -> false
      System.get_env(flag) == "0" -> false
      switch in System.argv() -> false
      on_by_default? -> true
      System.get_env(flag) == "1" -> true
      "--" <> String.downcase(flag) in System.argv() -> true
      true -> false
    end
  end

end
