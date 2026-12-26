defmodule Caliper.Integrations.ReqLLM do
  @moduledoc """
  LLM metrics from [`req_llm`](https://hexdocs.pm/req_llm) — latency, tokens,
  cost and time-to-first-chunk.

      integration Caliper.Integrations.ReqLLM

  Requires `req_llm ~> 1.18`, the release that stabilized the telemetry
  contract. Native `[:req_llm, :request, *]` events arrived in 1.8.0; anything
  older emits nothing and this integration records nothing.

  ## Why the request span, and nothing else

  `req_llm` publishes nine events, but only three are `Stable`
  (`ReqLLM.Telemetry.stable_events/0`) and fire at most once per request:
  `:start`, `:stop` and `:exception`. Everything here hangs off `:stop` and
  `:exception`, plus the cheap `:retry` and `tool_call_args_lost` counters.

  `[:req_llm, :reasoning, :update]` is deliberately **not** attached. Its
  `milestone: :usage_updated` fires every time the reasoning-token count
  changes during a stream — potentially hundreds of times per request — and
  the event carries no measurement beyond `system_time`. The other two
  milestones are deduplicated, but a handler cannot subscribe to a subset of
  one event name, so attaching means paying dispatch for all three.
  Everything it reports is already on `:stop` under `metadata.reasoning`.

  `[:req_llm, :token_usage]` is also skipped. Its docs claim it fires for
  streaming *and* non-streaming, but in 1.33.0 `emit_token_usage/3` is gated
  on an option only the two streaming call sites pass, so a metric built on it
  silently under-counts every synchronous request. Its `tokens` measurement is
  a nested map rather than a number, too.

  ## Tokens and cost live in metadata

  `stop_measurements/1` contains only `duration` and `system_time`. Token
  counts and cost are in `metadata.usage`, so every token metric here reads
  metadata through a `measure:` function. A missing or `nil` value records
  nothing rather than zero — "the provider did not report" and "zero tokens"
  are different facts, and a zero would flatten the average.

  Cost is a float in USD and is stored as fixed point with microdollar
  resolution (`sum_scale: 1_000_000`); sub-cent per-request costs would
  otherwise truncate to nothing. Cost keys are absent entirely when the model
  has no pricing data or prices in a currency other than USD, so
  `cost_usd_total` counts only priced calls.

  ## Cross-provider token sums need care

  `usage.input_includes_cached` flips the meaning of `input_tokens`: OpenAI
  reports cache reads *inside* the input count, Anthropic reports them
  *outside*. Summing `tokens_input_total` across both providers therefore adds
  two different quantities. Always group by `provider`, or compare
  `tokens_cache_read_total` separately.

  ## Finch underneath

  `req_llm` runs one Finch instance, `ReqLLM.Finch`. Add
  `Caliper.Integrations.Finch` for connection pool saturation, connect time
  and per-attempt HTTP status — none of which `req_llm` reports itself. The
  two do not overlap: one request here can be several Finch requests.

  ## Streaming measures something different

  On the streaming path `:start` is emitted in the caller's process and
  `:stop` in the `StreamServer`, when the stream finishes being *consumed*. So
  `request_duration` for `mode="stream"` is time-to-last-chunk, not time until
  the call returned. `time_to_first_chunk` is the latency a user perceives.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:model_tag` — tag by model id, default `true`
    * `:max_series` — cardinality cap per metric, default `1_000`
    * `:additional_tags` — extra tag specs for the request metrics
  """

  use Caliper.Integration, name: :req_llm, requires: ReqLLM, prefix: [:req_llm]

  # Bounded domains, verified against req_llm 1.33.0.
  @operations [
    :chat,
    :object,
    :evaluate,
    :embedding,
    :rerank,
    :image,
    :speech,
    :transcription,
    :ocr
  ]
  @modes [:sync, :stream]
  @transports [:req, :finch, :websocket, :in_process]
  @finish_reasons [
    :stop,
    :length,
    :tool_calls,
    :content_filter,
    :error,
    :cancelled,
    :incomplete,
    :unknown
  ]
  @unknown "unknown"

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:model_tag, default: true, doc: "Tag metrics with the model id.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")
  option(:additional_tags, default: [], doc: "Extra tag specs for the request metrics.")

  event [:req_llm, :request, :stop] do
    tag(:provider)
    tag(:operation, values: @operations)
    tag(:mode, values: @modes)
    tag(:transport, values: @transports)
    tag(:finish_reason, values: @finish_reasons, default: @unknown)

    counter(:requests,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "LLM requests that completed, counted once per logical request including retries."
    )

    histogram(:request_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "End-to-end request time. For mode=stream this is time to last chunk, not to return."
    )

    # Streaming only, and only once a non-empty content or tool chunk arrives —
    # thinking-only and empty chunks deliberately do not start the clock. A
    # synchronous request has no `:streaming` key at all, so the measure
    # returns nil and nothing is recorded.
    histogram(:time_to_first_chunk,
      measure: &__MODULE__.first_chunk/2,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Latency to the first content chunk of a streamed response. The perceived latency."
    )

    sum(:tokens_input,
      measure: &__MODULE__.input_tokens/2,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Prompt tokens. Whether cache reads are included differs by provider; group by provider."
    )

    sum(:tokens_output,
      measure: &__MODULE__.output_tokens/2,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Completion tokens."
    )

    sum(:tokens_reasoning,
      measure: &__MODULE__.reasoning_tokens/2,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Thinking tokens, when the provider exposes them."
    )

    sum(:tokens_cache_read,
      measure: &__MODULE__.cache_read_tokens/2,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Prompt tokens served from the provider's cache. The savings side of prompt caching."
    )

    sum(:tokens_cache_write,
      measure: &__MODULE__.cache_write_tokens/2,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Prompt tokens written to the provider's cache. The cost side of prompt caching."
    )

    # USD, as fixed point: `sum_scale` stores microdollars so a $0.0003 call
    # does not truncate to zero.
    sum(:cost_usd,
      measure: &__MODULE__.cost/2,
      sum_scale: 1_000_000,
      tags: request_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Request cost in USD. Counts only models req_llm has pricing data for."
    )
  end

  event [:req_llm, :request, :exception] do
    tag(:provider)
    tag(:operation, values: @operations)
    tag(:mode, values: @modes)
    tag(:status_class, fun: &__MODULE__.status_class/1, values: ~w(2xx 4xx 5xx none))

    counter(:request_exceptions,
      tags: exception_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Requests that failed. Exactly one terminal event fires per request, never both."
    )

    histogram(:request_exception_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: exception_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "How long a failing request took before it gave up."
    )
  end

  # Fires only when a retry happens, so a counter here is free in the happy
  # path. The rate against `requests` is the provider-instability signal.
  event [:req_llm, :request, :retry] do
    tag(:provider)
    tag(:operation, values: @operations)

    counter(:request_retries,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Request attempts that were retried. Compare against requests for a retry rate."
    )
  end

  # A provider truncated or malformed a tool call so badly that its arguments
  # could not be recovered. Rare, and a silent correctness failure otherwise.
  event [:req_llm, :tool_call_args_lost] do
    tag(:tool_name, default: @unknown)
    tag(:reason, default: @unknown)

    counter(:tool_call_args_lost,
      measure: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool calls whose arguments were lost to a truncated or malformed provider response."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag sets
  # ---------------------------------------------------------------------------

  # Block-level `tag` declarations are shared by every metric in the block and
  # are *prepended* to whatever a metric lists here, so these return only the
  # extras. Repeating a block tag would emit the label twice — once as the
  # block resolved it, once raw.
  @doc false
  def request_tags(opts), do: maybe_model(opts) ++ Keyword.fetch!(opts, :additional_tags)

  @doc false
  def exception_tags(opts), do: request_tags(opts)

  # `metadata.model` is a `%LLMDB.Model{}` struct, never a string. Tagging the
  # struct would mint a series per struct shape; `model.id` is the usable
  # field. It is free-form — req_llm has allowed unknown model ids with a
  # warning since 1.17.0 — so it is capped by `:max_series` rather than
  # enumerated, and can be switched off entirely.
  defp maybe_model(opts) do
    if Keyword.fetch!(opts, :model_tag),
      do: [model: [from: [:model, :id], default: @unknown]],
      else: []
  end

  # ---------------------------------------------------------------------------
  # Measurements that live in metadata
  # ---------------------------------------------------------------------------

  @doc false
  def first_chunk(_measurements, %{streaming: %{time_to_first_chunk: ttfc}}) when is_number(ttfc),
    do: ttfc

  def first_chunk(_measurements, _metadata), do: nil

  @doc false
  def input_tokens(_m, meta), do: usage(meta, :input_tokens)

  @doc false
  def output_tokens(_m, meta), do: usage(meta, :output_tokens)

  @doc false
  def reasoning_tokens(_m, meta), do: usage(meta, :reasoning_tokens)

  @doc false
  def cache_read_tokens(_m, meta), do: usage(meta, :cache_read_tokens)

  @doc false
  def cache_write_tokens(_m, meta), do: usage(meta, :cache_write_tokens)

  @doc false
  def cost(_m, meta), do: usage(meta, :total_cost)

  # `usage` is present but `nil` when the provider reported nothing, and
  # individual keys are absent rather than zero. Returning `nil` records
  # nothing: a zero would claim the call used no tokens.
  defp usage(%{usage: usage}, key) when is_map(usage) do
    case usage do
      %{^key => value} when is_number(value) -> value
      _ -> nil
    end
  end

  defp usage(_metadata, _key), do: nil

  # ---------------------------------------------------------------------------
  # Derived tags
  # ---------------------------------------------------------------------------

  # A transport-level failure carries no status at all, so the class has a
  # fourth value rather than a missing tag.
  @doc false
  def status_class(%{http_status: status}) when is_integer(status) do
    cond do
      status < 300 -> "2xx"
      status < 500 -> "4xx"
      true -> "5xx"
    end
  end

  def status_class(_metadata), do: "none"
end
