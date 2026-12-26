defmodule Caliper.Test.Fixtures do
  @moduledoc false

  defmodule DemoIntegration do
    @moduledoc false
    use Caliper.Integration, name: :demo, prefix: [:demo]

    option(:event_prefix, default: [:demo, :http])
    option(:host, required: true)

    event Keyword.fetch!(opts, :event_prefix) ++ [:stop] do
      tag(:method, values: ~w(GET POST))
      tag(:status, from: [:conn, :status])

      counter(:requests, doc: "Requests served")

      histogram(:duration,
        measure: :duration,
        unit: {:native, :millisecond},
        doc: "Request duration"
      )

      sum(:response_bytes, measure: :resp_bytes, unit: :byte, doc: "Bytes written")
    end

    event [:demo, :cache] do
      tag(:result, values: ~w(hit miss))
      counter(:cache_lookups, doc: "Cache lookups")
    end

    poll every: 50 do
      gauge(:uptime, measure: {__MODULE__, :uptime, []}, unit: :second, doc: "Uptime")

      gauge(:queue_depth,
        measure: {__MODULE__, :queue_depths, []},
        tags: [:queue],
        doc: "Queue depth"
      )
    end

    @doc false
    def uptime, do: 42

    @doc false
    def queue_depths, do: [[queue: "default"], [queue: "mailers"]] |> Enum.map(&{&1, 7})
  end

  defmodule SharedNameIntegration do
    @moduledoc false
    use Caliper.Integration, name: :shared, prefix: [:jobs]

    # Two declarations, one exported family, two different source events: the
    # shape Oban needs for success and failure, and the shape that produces an
    # invalid scrape if the exporter groups by metric instead of by name.
    event [:shared, :job, :stop] do
      tag(:state, values: [:success])
      counter(:processed, doc: "Jobs that reached a terminal state")
    end

    event [:shared, :job, :exception] do
      tag(:state, values: [:failure])
      counter(:processed, doc: "Jobs that reached a terminal state")
    end
  end

  defmodule SharedNameReporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(SharedNameIntegration)
  end

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(DemoIntegration, host: "localhost")

    counter(:signups, doc: "Signups", tags: [plan: ~w(free pro)])
    gauge(:temperature, doc: "Ambient temperature", unit: :celsius)
    histogram(:payload, doc: "Payload size", unit: :byte, buckets: [100, 1_000, 10_000])
  end
end
