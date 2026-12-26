defmodule Caliper.Integrations.Absinthe do
  @moduledoc """
  GraphQL metrics from Absinthe's `[:absinthe, *]` telemetry events.

      integration Caliper.Integrations.Absinthe
      integration Caliper.Integrations.Absinthe, operation_names: ["GetUser", "CreateOrder"]

  A GraphQL API has no route label: every request is `POST /graphql`, so the
  HTTP integration reports one series for the whole schema. The operation span
  is the only usable breakdown, which is what makes this integration worth
  having even when `Caliper.Integrations.Plug` is already installed.

  `response_errors` is the other metric no HTTP integration can produce:
  GraphQL answers `200 OK` with an `errors` key, so status-code metrics report a
  healthy service during a total resolver outage.

  ## The per-field event is not attached

  `[:absinthe, :resolve, :field, :start | :stop]` fires per resolved field, per
  object, per request: a list of 100 users with 10 resolver-backed fields each
  is 1,000 event pairs for one HTTP request, each carrying a full
  `%Absinthe.Resolution{}` (parent value, arguments, and the context — usually
  including the current user).

  Absinthe does bound this: the telemetry middleware is only prepended to fields
  that have middleware of their own, so fields resolved by the implicit map-get
  emit nothing, and introspection fields are excluded outright. It is a smaller
  hazard than it looks, but it is still two dispatches per resolver per request,
  and a naive field-name label is a new series per field across the schema.

  There is no option to attach it. Field timing is a tracing question; a user
  who genuinely wants a histogram for three known fields should attach a handler
  with that allow-list in it and feed a metric declared on the reporter.

  Field spans also leak by construction — `on_complete/2` only matches a
  resolved field, so a field that never resolves emits `:start` with no `:stop`
  — which is harmless for counters and fatal for anything keeping per-span
  state.

  ## Operation name

  `operation_name` is **client-supplied**. It is readable only on `:stop` and
  `:exception`, via `Absinthe.Blueprint.current_operation/1` — on `:start` the
  blueprint has not been parsed yet, so neither the name nor the type exists.

  By default every name is kept and `:max_series` is what bounds it; beyond the
  cap, names fold into the `#{Caliper.overflow_value()}` series and the
  per-type totals stay exact. Pass `:operation_names` to switch to an
  allow-list, which collapses everything unlisted into `"other"` before a series
  is ever created. `operation_type` (`:query`, `:mutation`, `:subscription`) is
  bounded by the language and always safe.

  ## Absinthe versions

  Three of these events arrived after the rest, and a handler for one that never
  fires costs nothing:

    * `[:absinthe, :execute, :operation, :exception]` — Absinthe 1.13.0+
    * `[:absinthe, :middleware, :batch, :timeout]` — Absinthe 1.7.9+; before
      that a batch timeout only `exit`ed
    * `end_time_mono` in `:stop` measurements — Absinthe 1.7.1+; unused here,
      `:duration` has been present since 1.5.0

  Absinthe emits **no `:stop` when `:exception` fires**, so operation throughput
  is `operations + operation_exceptions`, and a success rate must use that sum
  as its denominator. This is the same split as the Oban integration.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:operation_names` — `:all` (default) or a list of names kept as tags
    * `:max_series` — cardinality cap per metric, default `500`
  """

  use Caliper.Integration, name: :absinthe, requires: Absinthe, prefix: [:absinthe]

  # Absinthe is optional: an application without it must still compile without
  # a warning for the blueprint accessor below.
  @compile {:no_warn_undefined, Absinthe.Blueprint}

  @other "other"
  @types [:query, :mutation, :subscription, :unknown]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:operation_names, default: :all, doc: "`:all`, or the operation names kept as tags.")
  option(:max_series, default: 500, doc: "Cardinality cap per metric.")

  event [:absinthe, :execute, :operation, :stop] do
    tag(:operation_type, fun: &__MODULE__.operation_type/1, values: @types)
    tag(:operation_name, fun: name_extractor(opts))

    counter(:operations,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "GraphQL operations executed without raising."
    )

    histogram(:operation_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent executing a GraphQL document, end to end."
    )

    sum(:response_errors,
      measure: &__MODULE__.response_errors/2,
      unit: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Errors returned in the GraphQL response body, which is still an HTTP 200."
    )
  end

  event [:absinthe, :execute, :operation, :exception] do
    tag(:operation_type, fun: &__MODULE__.operation_type/1, values: @types)
    tag(:kind, values: [:error, :exit, :throw])

    counter(:operation_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "GraphQL operations that raised; no :stop is emitted for these."
    )
  end

  event [:absinthe, :subscription, :publish, :stop] do
    # Untagged on purpose: a publish runs the document for every subscriber of
    # one field, and the blueprint's operation name is nil for all of them.
    histogram(:subscription_publish_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      doc: "Time spent fanning one mutation out to the subscribers of a field."
    )
  end

  event [:absinthe, :middleware, :batch, :stop] do
    # The batch function is `{module, function}` or `{module, function, config}`
    # and the config is application data; the two code-bounded elements are
    # tagged and the rest is dropped.
    tag(:batch_module, fun: &__MODULE__.batch_module/1)
    tag(:batch_function, fun: &__MODULE__.batch_function/1)

    histogram(:batch_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time one middleware batch function took to resolve its whole batch."
    )

    sum(:batch_items,
      measure: &__MODULE__.batch_items/2,
      unit: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Field results aggregated into middleware batches."
    )
  end

  event [:absinthe, :middleware, :batch, :timeout] do
    # The timeout event is emitted from a different place than the span and
    # names the batch function as an already-inspected string in `:fn`; there is
    # no `:batch_fun` key to reuse here.
    tag(:batch_fun, from: :fn)

    counter(:batch_timeouts,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Middleware batches that timed out, degrading the response into partial errors."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  # Resolved once, at boot: the common case is a bare capture, and only an
  # explicit allow-list needs a closure.
  defp name_extractor(opts) do
    case Keyword.fetch!(opts, :operation_names) do
      :all ->
        &__MODULE__.operation_name/1

      allowed ->
        allowed = MapSet.new(List.wrap(allowed))
        fn metadata -> allowed_name(allowed, operation_name(metadata)) end
    end
  end

  defp allowed_name(allowed, name) do
    if MapSet.member?(allowed, name), do: name, else: @other
  end

  @doc """
  The client-supplied operation name, or `"anonymous"` when the document named
  no operation and `"unknown"` when none was selected (a parse or validation
  failure, or an exception before selection).
  """
  @spec operation_name(map()) :: String.t()
  def operation_name(metadata) do
    case current_operation(metadata) do
      %{name: name} when is_binary(name) -> name
      %{} -> "anonymous"
      nil -> "unknown"
    end
  end

  @doc "The operation type, which the GraphQL grammar bounds to three values."
  @spec operation_type(map()) :: :query | :mutation | :subscription | :unknown
  def operation_type(metadata) do
    case current_operation(metadata) do
      %{type: type} when type in [:query, :mutation, :subscription] -> type
      _ -> :unknown
    end
  end

  # `current_operation/1` is an `Enum.find/2` over the document's operations,
  # which is one element for all but multi-operation documents.
  defp current_operation(%{blueprint: %{operations: _} = blueprint}),
    do: Absinthe.Blueprint.current_operation(blueprint)

  defp current_operation(_metadata), do: nil

  @doc "Module of a middleware batch function."
  @spec batch_module(map()) :: module() | String.t()
  def batch_module(%{batch_fun: {module, _fun}}), do: module
  def batch_module(%{batch_fun: {module, _fun, _config}}), do: module
  def batch_module(_metadata), do: "unknown"

  @doc "Function name of a middleware batch function."
  @spec batch_function(map()) :: atom() | String.t()
  def batch_function(%{batch_fun: {_module, fun}}), do: fun
  def batch_function(%{batch_fun: {_module, fun, _config}}), do: fun
  def batch_function(_metadata), do: "unknown"

  # ---------------------------------------------------------------------------
  # Measurements
  # ---------------------------------------------------------------------------

  @doc "Errors carried in the GraphQL response body of a finished operation."
  @spec response_errors(map(), map()) :: non_neg_integer()
  def response_errors(_measurements, %{blueprint: %{result: %{errors: errors}}})
      when is_list(errors),
      do: length(errors)

  def response_errors(_measurements, _metadata), do: 0

  @doc "Field results aggregated into one middleware batch."
  @spec batch_items(map(), map()) :: non_neg_integer()
  def batch_items(_measurements, %{batch_data: data}) when is_list(data), do: length(data)
  def batch_items(_measurements, _metadata), do: 0
end
