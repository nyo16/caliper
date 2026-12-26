defmodule Caliper.Integrations.Oban do
  @moduledoc """
  Job metrics from Oban's `[:oban, :job, *]` and `[:oban, :engine, *]` events.

      integration Caliper.Integrations.Oban

  Successful and failed executions are separate metric families (`jobs` and
  `job_exceptions`), because a Prometheus metric family can be sourced from
  exactly one telemetry event and Oban reports the two outcomes on different
  events. Total throughput is `jobs + job_exceptions`; that is also how prom_ex
  splits them.

  `worker` is the tag that can grow without bound — a dynamically generated
  worker module, or a worker renamed in a deploy, is a new series forever — so
  every metric here carries `:max_series`. Beyond the cap, further workers fold
  into the `#{Caliper.overflow_value()}` series and the queue-level totals stay
  exact.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:max_series` — cardinality cap per metric, default `500`
  """

  use Caliper.Integration, name: :oban, requires: Oban, prefix: [:oban]

  @states [:success, :failure, :cancelled, :discard, :snoozed]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 500, doc: "Cardinality cap per metric.")

  event [:oban, :job, :stop] do
    tag(:queue, from: [:job, :queue])
    tag(:worker, from: [:job, :worker])
    tag(:state, values: @states)

    counter(:jobs,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Jobs that finished without raising."
    )

    histogram(:job_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent executing a job."
    )

    histogram(:job_queue_time,
      measure: :queue_time,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time a job waited between being scheduled and being executed."
    )
  end

  event [:oban, :job, :exception] do
    tag(:queue, from: [:job, :queue])
    tag(:worker, from: [:job, :worker])
    tag(:state, values: @states)
    tag(:kind, values: [:error, :exit, :throw])

    counter(:job_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Jobs that failed with an exception, exit or throw."
    )

    histogram(:job_exception_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent on a job before it failed."
    )
  end

  event [:oban, :engine, :insert_job, :stop] do
    tag(:queue, from: [:job, :queue])
    tag(:worker, from: [:job, :worker])

    counter(:jobs_inserted,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Jobs inserted into the queue."
    )
  end

  event [:oban, :engine, :fetch_jobs, :stop] do
    histogram(:fetch_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      doc: "Time a producer spent fetching the next batch of jobs to run."
    )
  end
end
