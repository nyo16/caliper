defmodule Caliper.Integrations.Swoosh do
  @moduledoc """
  Email delivery metrics from Swoosh's `[:swoosh, :deliver | :deliver_many, *]`
  spans.

      integration Caliper.Integrations.Swoosh
      integration Caliper.Integrations.Swoosh, adapters: %{MyApp.Mailer => Swoosh.Adapters.Mailgun}

  ## Two families, not one

  `Mailer.deliver_many/2` fires `[:swoosh, :deliver_many, *]` once for a whole
  list of emails, not once per recipient. Folding it into the single-delivery
  counters would make "emails sent" mean two different things depending on how
  the caller sent them, so the bulk path gets its own `bulk_*` family plus a
  `bulk_emails` sum of the batch length — the only place a per-email count is
  recoverable.

  ## Errors are not exceptions

  An adapter that rejects a message returns `{:error, reason}`; it does not
  raise. Swoosh reports that on `:stop` with an `:error` key, so an error rate
  built from `:exception` alone reads zero while every send is failing.
  `delivery_errors` counts the `:stop`-with-`:error` path and
  `delivery_exceptions` the raising one.

  ## Cardinality and PII

  The metadata carries the `%Swoosh.Email{}` itself. Recipients, subject,
  bodies, headers and `provider_options` are never read here: they are
  unbounded *and* personal data, and `:result` holds provider message ids. The
  delivery config can hold an `api_key`, so only its `:adapter` key is touched.

  `adapter` is resolved from the mailer once and memoized: first from the config
  passed to `deliver/2`, then from `Application.get_env/2` for the OTP
  application that owns the mailer module. An umbrella whose mailer lives in a
  different application than its `otp_app:` cannot be resolved that way — name
  it explicitly with `:adapters`.

  In `:dev` and `:test` the adapter is `Swoosh.Adapters.Local` / `.Test`, and
  the events still fire. Tagging by adapter is what keeps those separable from
  real sends.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:adapters` — explicit `%{mailer => adapter}` map, default `%{}`
    * `:max_series` — cardinality cap per metric, default `200`
  """

  use Caliper.Integration, name: :swoosh, requires: Swoosh, prefix: [:swoosh]

  @cache :caliper_swoosh_adapters
  @kinds [:error, :exit, :throw]
  @unknown "unknown"

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:adapters, default: %{}, doc: "Explicit mailer => adapter map.")
  option(:max_series, default: 200, doc: "Cardinality cap per metric.")

  event [:swoosh, :deliver, :stop] do
    tag(:mailer)
    tag(:adapter, fun: adapter_extractor(opts))

    counter(:deliveries,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Calls to Mailer.deliver/2 that completed, successfully or not."
    )

    histogram(:delivery_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in Mailer.deliver/2, including reading attachments."
    )

    counter(:delivery_errors,
      keep: &__MODULE__.error?/1,
      tags: [error: [fun: &__MODULE__.error_class/1]],
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Deliveries the adapter rejected with {:error, reason}."
    )
  end

  event [:swoosh, :deliver, :exception] do
    tag(:mailer)
    tag(:adapter, fun: adapter_extractor(opts))
    tag(:kind, values: @kinds)

    counter(:delivery_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Deliveries that raised, exited or threw."
    )
  end

  event [:swoosh, :deliver_many, :stop] do
    tag(:mailer)
    tag(:adapter, fun: adapter_extractor(opts))

    counter(:bulk_deliveries,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Calls to Mailer.deliver_many/2 that completed, successfully or not."
    )

    sum(:bulk_emails,
      measure: &__MODULE__.email_count/2,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Emails handed to Mailer.deliver_many/2."
    )

    histogram(:bulk_delivery_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in Mailer.deliver_many/2 for a whole batch."
    )

    counter(:bulk_delivery_errors,
      keep: &__MODULE__.error?/1,
      tags: [error: [fun: &__MODULE__.error_class/1]],
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Batches the adapter rejected with {:error, reason}."
    )
  end

  event [:swoosh, :deliver_many, :exception] do
    tag(:mailer)
    tag(:adapter, fun: adapter_extractor(opts))
    tag(:kind, values: @kinds)

    counter(:bulk_delivery_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Batch deliveries that raised, exited or threw."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  # Resolved once, at boot. With no explicit map the common case is a bare
  # capture with no environment at all; the override closure is built here,
  # once, rather than per event.
  defp adapter_extractor(opts) do
    _cache = ensure_cache()

    case Keyword.fetch!(opts, :adapters) do
      empty when map_size(empty) == 0 -> &__MODULE__.adapter/1
      map -> fn metadata -> override(map, metadata) end
    end
  end

  defp override(map, %{mailer: mailer} = metadata) do
    case map do
      %{^mailer => adapter} -> adapter
      _unlisted -> adapter(metadata)
    end
  end

  defp override(_map, metadata), do: adapter(metadata)

  @doc "Adapter module behind a mailer, from the delivery config or the application env."
  @spec adapter(map()) :: module() | String.t()
  def adapter(metadata)

  def adapter(%{config: config, mailer: mailer}) when is_list(config) do
    # `deliver/2`'s own config wins: it is what the call actually used.
    case Keyword.get(config, :adapter) do
      nil -> configured_adapter(mailer)
      adapter -> adapter
    end
  end

  def adapter(%{mailer: mailer}), do: configured_adapter(mailer)
  def adapter(_metadata), do: @unknown

  defp configured_adapter(mailer) do
    case :ets.lookup_element(@cache, mailer, 2, nil) do
      nil -> memoize(mailer)
      adapter -> adapter
    end
  rescue
    # No cache table (the reporter that owns it is gone, or the tag is being
    # used outside one). Correctness does not depend on the memo.
    ArgumentError -> resolve(mailer)
  end

  defp memoize(mailer) do
    adapter = resolve(mailer)
    :ets.insert(@cache, {mailer, adapter})
    adapter
  end

  defp resolve(mailer) when is_atom(mailer) do
    with {:ok, app} <- :application.get_application(mailer),
         config when is_list(config) <- Application.get_env(app, mailer),
         adapter when is_atom(adapter) and adapter != nil <- Keyword.get(config, :adapter) do
      adapter
    else
      _unresolvable -> @unknown
    end
  end

  defp resolve(_mailer), do: @unknown

  @doc "True when a `:stop` event reports a rejected delivery rather than a result."
  @spec error?(map()) :: boolean()
  def error?(metadata), do: Map.has_key?(metadata, :error)

  @doc "Error class of a rejected delivery, bounded to the module or atom that names it."
  @spec error_class(map()) :: atom() | String.t()
  def error_class(%{error: %module{}}), do: module
  def error_class(%{error: error}) when is_atom(error), do: error
  def error_class(%{error: {error, _details}}) when is_atom(error), do: error
  def error_class(_metadata), do: @unknown

  @doc "Number of emails in a `deliver_many/2` batch. The emails themselves are never read."
  @spec email_count(map(), map()) :: non_neg_integer()
  def email_count(_measurements, %{emails: emails}) when is_list(emails), do: length(emails)
  def email_count(_measurements, _metadata), do: 0

  defp ensure_cache do
    :ets.new(@cache, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: :auto
    ])
  rescue
    # Another reporter booted first.
    ArgumentError -> @cache
  end
end
