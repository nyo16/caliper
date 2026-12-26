defmodule Caliper.Integrations.LangChain do
  @moduledoc """
  LLM, chain and tool metrics from
  [`langchain`](https://hexdocs.pm/langchain) — the Elixir LangChain by Mark
  Ericksen, not the Python one.

      integration Caliper.Integrations.LangChain

  Requires `langchain ~> 0.9`. That release renamed the chain metadata key
  `tool_count` to `tools_count`, routed every LLM call through
  `ChatModel.llm_telemetry_span/3`, and put streaming token usage on `:stop`.
  Before it, several of these metrics would be silently empty.

  ## The trap this integration exists to handle

  **A failed LLM call does not raise.** LangChain returns
  `{:error, %LangChainError{}}`, so `[:langchain, :llm, :call, :exception]`
  fires only for genuine raises, exits and throws — not for a rate limit, a
  timeout, or a refused request. The `:stop` event fires instead, carrying
  `metadata.result` as `{:error, _}`.

  So `llm_calls` is tagged `result` (`"ok"` / `"error"`), derived from
  `metadata.result`, and that — not the exception counter — is the error rate
  to alert on:

      sum(rate(my_app_langchain_llm_calls_total{result="error"}[5m]))
        / sum(rate(my_app_langchain_llm_calls_total[5m]))

  An integration that counted only `:exception` would report a perfect success
  rate through a total provider outage.

  ## Tokens

  `metadata.token_usage` is a `%LangChain.TokenUsage{}` with `input` and
  `output`, or `nil` when the provider reported nothing — and the key is
  dropped entirely if the enrichment function raised. Both cases record
  nothing rather than zero.

  There is **no total field and no cost field** anywhere in LangChain. Total is
  `input + output`; cost has to come from your own price table.
  `token_usage.raw` holds provider-shaped extras (cache reads, reasoning
  tokens) under keys that differ per provider, so it is not read here.

  ## Per-call and per-run tokens overlap

  `[:langchain, :chain, :execute, :stop]` carries tokens summed across the
  assistant messages of one `LLMChain.run/2`, which is the same work the
  per-call metrics already counted. **Never add `chain_tokens_*` to
  `llm_tokens_*`** — one run of three turns reports its tokens in both. Use the
  chain metrics for per-run distribution ("how many tokens does a conversation
  cost?") and the LLM metrics for throughput.

  Retries and fallbacks also multiply the LLM events: each attempt is its own
  `:start`/`:stop` pair inside one chain span.

  ## What is not attached

  `:on_llm_new_delta` is a **callback, not telemetry**, and fires per streamed
  chunk — thousands per response. LangChain deliberately emits no per-token
  telemetry; the only streaming event is `[:langchain, :llm, :stream,
  :first_token]`, once per call, which is where `time_to_first_token` comes
  from.

  `[:langchain, :llm, :prompt]` and `[:langchain, :llm, :response]` are once
  per call and cheap, but their metadata is the **entire prompt and the entire
  response**. Attaching would put user content in front of every handler, and
  the library treats subscribing to them as an explicit opt-in. Nothing here
  reads them.

  `[:langchain, :llm, :response, :non_streaming]` and `:streaming` are emitted
  by OpenAI and Anthropic only, so a metric on them silently under-reports
  every other provider. `[:langchain, :memory, *]` and `[:langchain,
  :retriever, *]` are reserved names that are never emitted.

  ## Cardinality

  Every span carries `call_id`, a fresh UUID — one series per request if
  tagged. It is for correlation, never a label. `arguments`, `tool_result`,
  `result`, `last_message` and `custom_context` are all payloads; the last
  routinely holds PIDs and whole conversations. None are read.

  `provider` is a closed set of 14 strings. `model` is free-form, capped by
  `:max_series` and switchable with `model_tag: false`.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:model_tag` — tag by model, default `true`
    * `:max_series` — cardinality cap per metric, default `1_000`
    * `:additional_tags` — extra tag specs for the LLM metrics
  """

  use Caliper.Integration,
    name: :langchain,
    requires: LangChain.Telemetry,
    prefix: [:langchain]

  @providers ~w(openai anthropic google vertex_ai xai mistralai perplexity ollama
                bumblebee deepseek orq aws_mantle openai_responses openai_compatible)
  @output_types ~w(text json)
  @results ~w(ok error)
  @kinds [:error, :throw, :exit]
  @unknown "unknown"

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:model_tag, default: true, doc: "Tag metrics with the model name.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")
  option(:additional_tags, default: [], doc: "Extra tag specs for the LLM metrics.")

  event [:langchain, :llm, :call, :stop] do
    tag(:provider, values: @providers, default: @unknown)
    tag(:output_type, values: @output_types, default: "text")
    tag(:result, fun: &__MODULE__.result/1, values: @results)

    counter(:llm_calls,
      tags: llm_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "LLM calls that completed. Tagged result=error for {:error, _}, which does not raise."
    )

    histogram(:llm_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: llm_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time for one LLM call. Retries and fallbacks each produce their own call."
    )

    sum(:llm_tokens_input,
      measure: &__MODULE__.input_tokens/2,
      tags: llm_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Prompt tokens. Absent when the provider reported no usage."
    )

    sum(:llm_tokens_output,
      measure: &__MODULE__.output_tokens/2,
      tags: llm_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Completion tokens. Absent when the provider reported no usage."
    )
  end

  # Only raises, exits and throws reach here. Ordinary API failures are
  # `:stop` with result=error; see the moduledoc.
  event [:langchain, :llm, :call, :exception] do
    tag(:provider, values: @providers, default: @unknown)
    tag(:kind, values: @kinds)

    counter(:llm_exceptions,
      tags: exception_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "LLM calls that raised, exited or threw. Not the API error rate — see llm_calls."
    )
  end

  # Once per streaming call, guarded by a process-dictionary flag, so this is
  # safe volume. It is the only source of time-to-first-token.
  event [:langchain, :llm, :stream, :first_token] do
    tag(:provider, values: @providers, default: @unknown)

    histogram(:llm_time_to_first_token,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: first_token_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Latency to the first streamed token. The perceived latency of a streaming response."
    )
  end

  event [:langchain, :chain, :execute, :stop] do
    tag(:chain_type, default: @unknown)
    tag(:result, fun: &__MODULE__.result/1, values: @results)

    counter(:chain_runs,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Completed LLMChain.run/2 calls, one per run rather than per LLM turn."
    )

    histogram(:chain_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Wall time of a whole chain run, including every LLM turn and tool call."
    )

    histogram(:chain_tokens,
      measure: &__MODULE__.total_tokens/2,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tokens per chain run. Overlaps llm_tokens_* by construction — never add them."
    )
  end

  event [:langchain, :tool, :call, :stop] do
    tag(:tool_name, default: @unknown)
    tag(:async, values: [true, false], default: false)

    counter(:tool_calls,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool invocations that completed. Several per assistant turn is normal."
    )

    histogram(:tool_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool execution time. Async tools report from inside their Task."
    )
  end

  event [:langchain, :tool, :call, :exception] do
    tag(:tool_name, default: @unknown)
    tag(:kind, values: @kinds)

    counter(:tool_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool invocations that raised, exited or threw."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag sets
  # ---------------------------------------------------------------------------

  # Block-level `tag` declarations already apply to every metric in the block,
  # so these add only what the block did not declare. Listing a block tag again
  # emits its label twice.
  @doc false
  def llm_tags(opts), do: maybe_model(opts) ++ Keyword.fetch!(opts, :additional_tags)

  @doc false
  def exception_tags(opts), do: llm_tags(opts)

  @doc false
  def first_token_tags(opts), do: maybe_model(opts)

  defp maybe_model(opts) do
    if Keyword.fetch!(opts, :model_tag), do: [model: [default: @unknown]], else: []
  end

  # ---------------------------------------------------------------------------
  # Measurements and derived tags
  # ---------------------------------------------------------------------------

  # `{:error, _}` is a normal return from an LLM call, and it arrives on
  # `:stop`. Without this the error rate is invisible.
  @doc false
  def result(%{result: {:error, _}}), do: "error"
  def result(%{result: :error}), do: "error"
  def result(_metadata), do: "ok"

  @doc false
  def input_tokens(_m, %{token_usage: %{input: input}}) when is_integer(input), do: input
  def input_tokens(_m, _metadata), do: nil

  @doc false
  def output_tokens(_m, %{token_usage: %{output: output}}) when is_integer(output), do: output
  def output_tokens(_m, _metadata), do: nil

  # `%TokenUsage{}` has no total field; nil components count as zero, matching
  # `TokenUsage.total/1`.
  @doc false
  def total_tokens(_m, %{token_usage: %{input: input, output: output}}) do
    case {input, output} do
      {nil, nil} -> nil
      {i, o} -> (i || 0) + (o || 0)
    end
  end

  def total_tokens(_m, _metadata), do: nil
end
