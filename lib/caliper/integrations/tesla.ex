defmodule Caliper.Integrations.Tesla do
  @moduledoc """
  Outbound HTTP metrics from `Tesla.Middleware.Telemetry`.

      integration Caliper.Integrations.Tesla

  Tesla is the one library here that is **opt-in per client**: nothing is
  emitted unless the middleware is in that client's stack, so a client built in
  a dependency or in another part of the application stays invisible.

      Tesla.client([
        Tesla.Middleware.KeepRequest,
        Tesla.Middleware.PathParams,
        Tesla.Middleware.Telemetry
      ])

  Place `Telemetry` last — closest to the adapter — or the duration includes
  the middleware above it.

  ## The `url` tag

  On the happy path `env.url` is the **resolved** URL, with path params already
  substituted: `/users/8f3a-…`. Tagging it is one time series per id, forever.
  This integration never reads it as a label.

  The templated form lives at `env.opts[:req_url]`, and only when
  `Tesla.Middleware.KeepRequest` runs **before** `Tesla.Middleware.PathParams`
  (that ordering is what captures the URL before substitution). When it is
  present the `url` tag is the template. When it is not, the tag falls back to
  the host alone — still bounded, still useful for a per-upstream error rate —
  and a single `Logger.warning` explains how to get the template. The warning
  fires once per VM, not once per request.

  A client that interpolates ids straight into the URL string without
  `PathParams` has no template to recover; host-only labelling is the correct
  answer there, and the warning is the signal to add `PathParams`.

  ## The legacy event

  Tesla still emits a deprecated bare `[:tesla, :request]` event alongside the
  span, with its duration in **microseconds** rather than native units. Nothing
  here attaches to it, but it costs a dispatch per request. Turn it off:

      config :tesla, Tesla.Middleware.Telemetry, disable_legacy_event: true

  It is read with `Application.compile_env/3`, so this needs
  `mix deps.compile --force tesla` to take effect.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:additional_tags` — extra tag specs, e.g. a static `service` label
      injected through the middleware's own `:metadata` option
    * `:max_series` — cardinality cap per metric, default `1_000`
  """

  use Caliper.Integration, name: :tesla, requires: Tesla, prefix: [:tesla]

  require Logger

  @methods [:get, :post, :put, :patch, :delete, :head, :options, :trace]
  @kinds [:error, :exit, :throw]
  @unknown "unknown"
  @warn_key {__MODULE__, :url_warning}
  @warn_slot 1

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:additional_tags, default: [], doc: "Extra tag specs for the request metrics.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")

  event [:tesla, :request, :stop] do
    tag(:method, from: [:env, :method], values: @methods)
    tag(:status, from: [:env, :status])
    tag(:url, fun: url_extractor(opts))

    counter(:requests,
      tags: Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests completed by a Tesla client carrying the Telemetry middleware."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time from entering the Telemetry middleware to the adapter returning."
    )

    # Tesla reports an `{:error, reason}` return on `:stop`, not on
    # `:exception`: an adapter that fails to connect never raises. Counting
    # only exceptions would report a zero error rate for a dead upstream.
    counter(:request_errors,
      keep: &__MODULE__.error?/1,
      tags: [error: [fun: &__MODULE__.error_class/1]] ++ Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that returned {:error, reason}. On this path env.status is nil."
    )
  end

  event [:tesla, :request, :exception] do
    tag(:method, from: [:env, :method], values: @methods)
    tag(:kind, values: @kinds)
    tag(:reason, fun: &__MODULE__.reason_class/1)

    counter(:request_exceptions,
      tags: Keyword.fetch!(opts, :additional_tags),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that raised, exited or threw out of the middleware stack."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag extraction
  # ---------------------------------------------------------------------------

  # The flag is created here, at boot, in a single process — so the atomics ref
  # reaches `:persistent_term` with exactly one write and no init race, and the
  # observe path only ever reads it.
  defp url_extractor(_opts) do
    _ref = warn_flag()
    &__MODULE__.url/1
  end

  @doc """
  Bounded label for a Tesla request: the `PathParams` template when available,
  otherwise the host alone.

  Never the resolved `env.url`, which carries the substituted path params.
  """
  @spec url(map()) :: String.t()
  def url(metadata)

  def url(%{env: %{opts: opts, url: url}}) when is_list(opts) do
    case Keyword.get(opts, :req_url) do
      template when is_binary(template) -> template
      _missing -> host_only(url)
    end
  end

  def url(%{env: %{url: url}}), do: host_only(url)
  def url(_metadata), do: @unknown

  defp host_only(url) when is_binary(url) do
    warn_once()

    case URI.parse(url) do
      %URI{host: host} when is_binary(host) -> host
      _relative -> @unknown
    end
  end

  defp host_only(_url), do: @unknown

  @doc "True when a `:stop` event reports an adapter error rather than a response."
  @spec error?(map()) :: boolean()
  def error?(metadata), do: Map.has_key?(metadata, :error)

  @doc "Error class of a `:stop` error reason, bounded to the module or atom that names it."
  @spec error_class(map()) :: atom() | String.t()
  def error_class(%{error: %module{}}), do: module
  def error_class(%{error: error}) when is_atom(error), do: error
  def error_class(%{error: {error, _details}}) when is_atom(error), do: error
  def error_class(_metadata), do: @unknown

  @doc "Exception class of a `:reason`, bounded to the module or atom that names it."
  @spec reason_class(map()) :: atom() | String.t()
  def reason_class(%{reason: %module{}}), do: module
  def reason_class(%{reason: reason}) when is_atom(reason), do: reason
  def reason_class(%{reason: {reason, _stack}}) when is_atom(reason), do: reason
  def reason_class(_metadata), do: @unknown

  # ---------------------------------------------------------------------------
  # One-time warning
  # ---------------------------------------------------------------------------

  @doc """
  Re-arms the one-time `:req_url` warning.

  Exposed for tests; a running system wants the warning exactly once.
  """
  @spec reset_url_warning() :: :ok
  def reset_url_warning do
    :atomics.put(warn_flag(), @warn_slot, 0)
  end

  # `compare_exchange` is what makes this genuinely once: two concurrent
  # requests on a client without KeepRequest cannot both win the swap.
  defp warn_once do
    case :atomics.compare_exchange(warn_flag(), @warn_slot, 0, 1) do
      :ok -> Logger.warning(warning())
      _already -> :ok
    end
  end

  defp warn_flag do
    case :persistent_term.get(@warn_key, nil) do
      nil ->
        ref = :atomics.new(1, signed: false)
        :persistent_term.put(@warn_key, ref)
        ref

      ref ->
        ref
    end
  end

  defp warning do
    """
    Caliper: a Tesla :stop event arrived without env.opts[:req_url], so the \
    `url` tag falls back to the request host. To label by route template \
    instead, put Tesla.Middleware.KeepRequest before Tesla.Middleware.PathParams \
    in the client's middleware stack. This warning is logged once per VM.\
    """
  end
end
