defmodule Caliper.Integrations.PubsubGrpc do
  @moduledoc """
  Metrics for [`pubsub_grpc`](https://hex.pm/packages/pubsub_grpc), a Google
  Cloud Pub/Sub client over gRPC.

      integration Caliper.Integrations.PubsubGrpc

  Telemetry is always on — `:telemetry` is a hard dependency and every public
  function is wrapped in a span — so there is nothing to enable.

  Not to be confused with `Caliper.Sink.PubSub`, which uses the same library
  to *ship* Caliper's own metrics to a topic. Running both is fine and
  occasionally useful: the sink's publishes show up in these metrics, which
  makes the exporter's own cost visible.

  ## `operation` is the label that matters

  A closed set of 19 atoms — `publish`, `pull`, `acknowledge`,
  `modify_ack_deadline`, the topic/subscription/schema management calls — set
  from map literals inside the library, so a caller cannot inject a value.
  Every metric here is partitioned by it, which is what makes a single
  `requests_total` useful without a topic label.

  Two calls do not add values because they delegate: `publish_message/5`
  becomes a `publish` span and `nack/4` becomes a `modify_ack_deadline` one.
  A nack is therefore indistinguishable from a real deadline modification
  except by `ack_deadline_seconds == 0`.

  ## Errors are returned, not raised

  `:exception` is very nearly unreachable: validation failures return tuples,
  and even a gRPC connection process exiting mid-call is caught and converted
  to `{:error, %PubsubGrpc.Error{code: :unavailable}}`. The library documents
  this explicitly.

  So the error rate is built on `:stop` with `result`, not on `:exception`.
  The exception counter is still attached — it is nearly free and it catches
  genuine bugs — but alerting on it would alert on nothing.

  `error_code` is a closed set of 19 atoms taken from the error struct, which
  is the whole value of this integration over a generic gRPC one. The
  struct's `details` field is never read: the library marks it as
  credentials-adjacent and derives a redacted `Inspect` precisely to keep it
  out of logs.

  ## Validation failures are spans with no network in them

  A span wraps each public function *outside* validation, so a rejected
  argument produces a full `:stop` with `result: {:error, :validation_error}`
  and zero I/O. Those sub-microsecond spans land in the same latency
  histogram as real RPCs, and in quantity they drag every quantile down.

  They are not filtered out, because the count is the useful signal —
  `error_code="validation_error"` is exactly "calling code is wrong" — and a
  filter would hide it. The label separates them instead, so exclude them at
  query time when measuring real latency:

      histogram_quantile(0.99, sum by (le) (
        rate(pubsub_request_duration_milliseconds_bucket{
          error_code!="validation_error"
        }[5m])
      ))

  ## Topic and subscription collapse until you declare them

  Both are user-controlled strings with no enumeration anywhere in the
  library, and they are read straight from the caller's argument *before*
  validation — so a bad call puts an arbitrary term into metadata.

  By default both labels are present but pinned to `"all"`, which is one
  dense slab cell and no cardinality at all. Supply the ones you actually use
  and they become a real, still-bounded label:

      integration Caliper.Integrations.PubsubGrpc,
        topics: ["orders", "events"],
        subscriptions: ["orders-worker"]

  Anything outside the list folds into `__other__`, so cardinality stays
  bounded by the declaration rather than by traffic.

  `project_id` is deliberately never a label: it is one value per application
  in practice, so it would cost a label slot to carry a constant.

  ## Auth spans do not pair with requests

  `[:pubsub_grpc, :auth, :stop]` fires only on a token *fetch*. Cache hits
  emit nothing, concurrent waiters share one span, and a background
  refresh-ahead emits a span with no request behind it.

  Auth span count is therefore unrelated to request count — never build a
  ratio from the two. What it is good for is fetch latency and fetch
  failures, both of which show up as request latency if the token source is
  slow.

  ## The pool gauge is the best single health signal

  `GrpcConnectionPool.Pool.status/1` reports a four-state health atom plus
  in-flight and current size. `in_flight` approaching `expected_size` is
  saturation, and it is a local read.

  ## Overlapping spans below this one

  Each `[:pubsub_grpc, :request]` span contains a `[:grpc, :client, :rpc]`
  span from the gRPC client underneath. Attaching `Caliper.Integrations.GRPC`
  as well double-counts every Pub/Sub RPC in the gRPC metrics. That is a
  legitimate choice when other gRPC traffic shares the process — just read
  the two families separately rather than summing them.
  """

  use Caliper.Integration, name: :pubsub_grpc, requires: PubsubGrpc, prefix: [:pubsub]

  # Reached only behind `Code.ensure_loaded?/1`, but both live in optional
  # dependencies and so are absent from a build without them.
  @compile {:no_warn_undefined, [GrpcConnectionPool.Pool, PubsubGrpc.Config]}

  @other "__other__"
  @all "all"

  @operations ~w(
    create_topic get_topic delete_topic list_topics publish
    create_subscription get_subscription delete_subscription list_subscriptions
    pull acknowledge modify_ack_deadline
    list_schemas get_schema create_schema delete_schema
    validate_schema list_schema_revisions validate_message validate_message_with_schema
  )a

  # `PubsubGrpc.Error`'s own `@type code`, plus the `:unknown` that `classify/1`
  # synthesizes for an unrecognised error shape.
  @error_codes ~w(
    ok cancelled unknown invalid_argument deadline_exceeded not_found
    already_exists permission_denied resource_exhausted failed_precondition
    aborted out_of_range unimplemented internal unavailable data_loss
    unauthenticated validation_error connection_error none
  )a

  @auth_sources [:goth, :gcloud, :custom]
  @pool_states [:healthy, :degraded, :down, :draining]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 500, doc: "Cardinality cap per metric.")

  option(:topics,
    default: [],
    doc: "Topic ids to label. Empty drops the tag; anything outside the list folds to __other__."
  )

  option(:subscriptions,
    default: [],
    doc: "Subscription ids to label. Empty drops the tag."
  )

  option(:pool,
    default: nil,
    doc: "Connection pool to poll. Defaults to the library's configured pool."
  )

  option(:poll_rate, default: 15_000, doc: "Pool poll interval in milliseconds.")

  event [:pubsub_grpc, :request, :stop] do
    tag(:operation, values: @operations)
    tag(:status, fun: &__MODULE__.status/1, values: [:ok, :error])
    tag(:error_code, fun: &__MODULE__.error_code/1, values: @error_codes)
    tag(:topic, fun: topic_extractor(opts), values: domain(opts, :topics))
    tag(:subscription, fun: subscription_extractor(opts), values: domain(opts, :subscriptions))

    counter(:requests,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Pub/Sub API calls that completed. error_code=\"validation_error\" never left the VM."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Round trip of a Pub/Sub call. Filter error_code!=\"validation_error\" for real latency."
    )

    sum(:messages_published,
      measure: &__MODULE__.message_count/2,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages accepted by a publish call. Zero for every other operation."
    )

    sum(:messages_acked,
      measure: &__MODULE__.ack_count/2,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Ack ids in an acknowledge or modify_ack_deadline call."
    )
  end

  event [:pubsub_grpc, :request, :exception] do
    tag(:operation, values: @operations)
    tag(:kind, values: [:error, :exit, :throw])

    counter(:request_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Calls that raised. Near-always zero by design: failures return " <>
          "{:error, _} and surface on :stop instead."
    )
  end

  event [:pubsub_grpc, :auth, :stop] do
    tag(:source, values: @auth_sources)
    tag(:status, fun: &__MODULE__.status/1, values: [:ok, :error])

    counter(:auth_fetches,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Token fetches. Cache hits emit nothing, so this is not a per-request count."
    )

    histogram(:auth_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time to fetch a token. Shows up as request latency when the source is slow."
    )
  end

  event [:pubsub_grpc, :auth, :exception] do
    counter(:auth_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Token fetches that raised."
    )
  end

  poll every: Keyword.fetch!(opts, :poll_rate) do
    gauge(:pool_connections,
      measure: {__MODULE__, :pool_size, [Keyword.get(opts, :pool)]},
      tags: [:state],
      doc: "Connections in the gRPC pool, current versus expected."
    )

    gauge(:pool_in_flight,
      measure: {__MODULE__, :pool_in_flight, [Keyword.get(opts, :pool)]},
      doc: "Requests in flight on the pool. Approaching pool_connections is saturation."
    )

    gauge(:pool_health,
      measure: {__MODULE__, :pool_health, [Keyword.get(opts, :pool)]},
      tags: [:state],
      doc: "1 on the pool's current state, 0 on the others."
    )
  end

  # ---------------------------------------------------------------------------
  # Tags
  # ---------------------------------------------------------------------------

  # Every metric in an event block carries that block's tags, so a tag cannot
  # be declared and then left off one metric. Declaring no topics therefore
  # collapses the label to a single `"all"` value rather than removing it:
  # the label is still in the exposition, and the series count does not move.
  defp domain(opts, key) do
    case Keyword.fetch!(opts, key) do
      [] -> [@all]
      values -> values ++ [@other]
    end
  end

  defp topic_extractor(opts), do: id_extractor(:topic_id, Keyword.fetch!(opts, :topics))

  defp subscription_extractor(opts),
    do: id_extractor(:subscription_id, Keyword.fetch!(opts, :subscriptions))

  defp id_extractor(_key, []), do: fn _metadata -> @all end

  defp id_extractor(key, allowed) do
    fn metadata ->
      case metadata do
        %{^key => value} when is_binary(value) ->
          if value in allowed, do: value, else: @other

        _ ->
          @other
      end
    end
  end

  @doc "Whether the call succeeded, from the span's `result`."
  @spec status(map()) :: :ok | :error
  def status(metadata)

  def status(%{result: :ok}), do: :ok
  def status(%{result: {:error, _}}), do: :error
  # `classify/1` returns a bare `:unknown` for an unrecognised return shape.
  def status(_metadata), do: :ok

  @doc """
  The error code, or `:none` on success.

  A closed set taken from the library's own `@type code`, which is what makes
  this safe as a dense label.
  """
  @spec error_code(map()) :: atom()
  def error_code(metadata)

  def error_code(%{result: {:error, code}}) when code in @error_codes, do: code
  def error_code(%{result: {:error, _other}}), do: :unknown
  def error_code(_metadata), do: :none

  @doc "Messages in a publish call, and zero for anything else."
  @spec message_count(map(), map()) :: non_neg_integer()
  def message_count(measurements, metadata)

  def message_count(_m, %{operation: :publish, message_count: count}) when is_integer(count),
    do: count

  def message_count(_m, _metadata), do: 0

  @doc "Ack ids in an acknowledge or deadline-modify call, and zero for anything else."
  @spec ack_count(map(), map()) :: non_neg_integer()
  def ack_count(measurements, metadata)

  def ack_count(_m, %{ack_count: count}) when is_integer(count), do: count
  def ack_count(_m, _metadata), do: 0

  # ---------------------------------------------------------------------------
  # Polling
  # ---------------------------------------------------------------------------

  @doc "Current and expected pool size."
  @spec pool_size(atom() | nil) :: [{keyword(), non_neg_integer()}]
  def pool_size(pool) do
    case status_of(pool) do
      %{current_size: current, expected_size: expected} ->
        [{[state: "current"], current}, {[state: "expected"], expected}]

      _ ->
        []
    end
  end

  @doc "Requests in flight on the pool."
  @spec pool_in_flight(atom() | nil) :: [{keyword(), non_neg_integer()}]
  def pool_in_flight(pool) do
    case status_of(pool) do
      %{in_flight: in_flight} -> [{[], in_flight}]
      _ -> []
    end
  end

  @doc "One series per health state, 1 on the current one."
  @spec pool_health(atom() | nil) :: [{keyword(), 0 | 1}]
  def pool_health(pool) do
    current =
      case status_of(pool) do
        %{status: status} -> status
        _ -> nil
      end

    for state <- @pool_states, do: {[state: state], if(state == current, do: 1, else: 0)}
  end

  # `status/1` rescues internally and reports `%{error: :pool_not_found}`
  # rather than raising, so a pool that is not up yet reads as no series
  # rather than a crashed poller.
  defp status_of(pool) do
    pool = pool || default_pool()

    if pool && Code.ensure_loaded?(GrpcConnectionPool.Pool) do
      GrpcConnectionPool.Pool.status(pool)
    end
  end

  defp default_pool do
    if Code.ensure_loaded?(PubsubGrpc.Config), do: PubsubGrpc.Config.pool_name()
  end
end
