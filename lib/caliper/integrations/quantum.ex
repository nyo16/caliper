defmodule Caliper.Integrations.Quantum do
  @moduledoc """
  Cron metrics from Quantum's `[:quantum, :job, *]` telemetry events.

      integration Caliper.Integrations.Quantum

  A silently dead cron is a classic outage, and the job span is the only signal
  Quantum emits about one.

  ## The `job` tag

  `job.name` defaults to `make_ref()`. An unnamed job therefore has a *fresh
  reference per scheduler boot*, and tagging by it mints a new series on every
  deploy, forever. The `job` tag here is the name only when it is an atom —
  which is what a job declared in config or added with `name:` has — and
  otherwise the module of the job's `{module, function, args}` task, falling
  back to `"anonymous"` for a job whose task is a bare function.

  Two unnamed jobs in the same module collapse into one series. That is the
  intended trade: a merged series is readable, a per-boot reference is not.

  ## Schedule changes

  `add`, `update` and `delete` are three separate events and one metric family,
  `job_changes`, told apart by the `change` tag. A metric family is normally
  sourced from exactly one event; the exporter groups by name, so three
  declarations agreeing on kind, unit and doc export one family.

  Note that `add` also fires once per active job when a scheduler boots and
  loads its jobs from storage, so the counter starts at the number of
  configured jobs rather than at zero.

  ## Two blind spots

  **The span runs on the executing node.** Quantum runs the task through
  `Task.Supervisor.async_nolink({supervisor, node}, ...)` and the
  `:telemetry.span/3` call is *inside* that task, so the events fire on the node
  that executed the job, not on the scheduler's node. Caliper must be running on
  every node that can execute a job, or the job's runs are invisible on the
  nodes that do not. The `:node` metadata is the node the run strategy picked,
  which is why it is not a tag here: in a rolling-deploy cluster it churns, and
  the useful breakdown (`scheduler`, `job`) is stable.

  **`overlap: false` skips emit nothing.** When a scheduled run is skipped
  because the previous run is still going, Quantum returns `:ok` without
  emitting any event at all. A job wedged behind a stuck run produces no
  exception, no stop, and no skip counter — it simply stops appearing. There is
  nothing to attach to, so the practical alarm is the absence of success:

      max_over_time(timestamp(changes(caliper_quantum_jobs_total[1h]) > 0)[1d:]) # last success

  Alert on time-since-last-success per `job`, not on an error rate.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:max_series` — cardinality cap per metric, default `200`
  """

  use Caliper.Integration, name: :quantum, requires: Quantum, prefix: [:quantum]

  @changes [:add, :update, :delete]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 200, doc: "Cardinality cap per metric.")

  event [:quantum, :job, :stop] do
    tag(:scheduler)
    tag(:job, fun: &__MODULE__.job/1)

    # Quantum has no notion of a failed job beyond raising: `:stop` fires for a
    # job that returned `{:error, _}` just as for one that returned `:ok`, and
    # `:result` is a free term that cannot be tagged. Failure means `:exception`.
    counter(:jobs,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Scheduled jobs that ran to completion."
    )

    histogram(:job_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time a scheduled job spent running."
    )
  end

  event [:quantum, :job, :exception] do
    tag(:scheduler)
    tag(:job, fun: &__MODULE__.job/1)
    tag(:kind, values: [:error, :exit, :throw])

    counter(:job_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Scheduled jobs that raised, exited or threw."
    )

    histogram(:job_exception_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time a scheduled job ran before it failed."
    )
  end

  event [:quantum, :job, :add] do
    tag(:scheduler)
    tag(:change, fun: &__MODULE__.added/1, values: @changes)

    counter(:job_changes,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Jobs added to, updated in or removed from a scheduler."
    )
  end

  event [:quantum, :job, :update] do
    tag(:scheduler)
    tag(:change, fun: &__MODULE__.updated/1, values: @changes)

    counter(:job_changes,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Jobs added to, updated in or removed from a scheduler."
    )
  end

  event [:quantum, :job, :delete] do
    tag(:scheduler)
    tag(:change, fun: &__MODULE__.deleted/1, values: @changes)

    counter(:job_changes,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Jobs added to, updated in or removed from a scheduler."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  @doc """
  A stable label for a job, never the `make_ref/0` an unnamed job carries.
  """
  @spec job(map()) :: atom() | String.t()
  def job(metadata)

  def job(%{job: %{name: name}}) when is_atom(name) and not is_nil(name), do: name
  def job(%{job: %{task: {module, _fun, _args}}}), do: module
  def job(_metadata), do: "anonymous"

  # The change kind is in the event name, not the metadata, so each of the three
  # events contributes it as a constant.
  @doc false
  def added(_metadata), do: :add

  @doc false
  def updated(_metadata), do: :update

  @doc false
  def deleted(_metadata), do: :delete
end
