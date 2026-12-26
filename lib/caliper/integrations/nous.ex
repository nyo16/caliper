defmodule Caliper.Integrations.Nous do
  @moduledoc """
  Agent, model and tool metrics from [`nous`](https://hexdocs.pm/nous), an LLM
  agent framework.

      integration Caliper.Integrations.Nous

  Requires `nous ~> 0.20`. That release renamed the rate-limiter metadata key
  `agent` to `agent_name` and introduced the `[:nous, :agent, :model, *]` and
  `[:nous, :agent, :tool_call, *]` spans that most of these metrics read.

  ## Eleven events out of sixty-five

  Nous emits 77 telemetry events across 65 names — more than any other library
  Caliper integrates. Turning them all into metrics would produce a dashboard
  nobody reads and a cardinality bill nobody budgeted. This integration
  attaches to eleven, chosen for operational signal:

  | Family | Events used |
  |---|---|
  | Run lifecycle | `run.stop`, `run.exception` |
  | LLM request | `model.stop`, `model.exception` |
  | Tools | `tool_call.stop`, `tool.execute.exception`, `tool.timeout` |
  | Degradation | `fallback.activated`, `agent.fallback.used` |
  | Safety | `input_guard.verdict` |
  | Capacity | `rate_limiter.unavailable` |

  ### What is deliberately skipped, and why

  `[:nous, :provider, :request, *]` and `[:nous, :provider, :stream, *]`
  **duplicate** `[:nous, :agent, :model, *]` for the same HTTP call, with
  strictly less information — no cache tokens, no time-to-first-token, no
  agent context. Attaching both double-counts every token and every second.
  The agent-level span wins.

  `[:nous, :hook, :execute, :start|:stop]` fires once per hook per hook-event.
  With five hooks and hook events at pre/post tool use and request boundaries,
  that is roughly ten events per tool call. Same for
  `[:nous, :*_guard, :strategy_verdict]`, one per strategy per message; the
  aggregate `input_guard.verdict` carries the same conclusion once.

  `[:nous, :agent, :iteration, *]` adds nothing over `run.stop`'s `iterations`
  measurement. Every `:start` event is skipped: they carry only `system_time`,
  the matching `:stop` already counts the operation, and `model.start` hauls
  the **entire message list** in metadata.

  `[:nous, :eval, *]` is an offline harness, not production traffic, and
  `sim.turn` carries the simulated user's message text and chain-of-thought.

  ## Streaming is safe

  There is no per-token or per-chunk event anywhere in Nous — the historical
  `[:nous, :provider, :stream, :chunk]` was removed as unreachable. Streaming
  is instrumented by recording the first-delta timestamp and emitting one
  `model.stop` at completion.

  One consequence: for a streamed run, `model.stop` and `run.stop` fire in the
  **consumer's** process, long after `run_stream/3` returned. A handler that
  reads `Logger.metadata()` would see the wrong process. Nothing here does.

  ## Time to first token

  `time_to_first_token` is present on `model.stop` **only for streamed
  requests that produced output**. That is why it is its own metric rather
  than a second measurement on the duration histogram — a missing measurement
  key would otherwise drop the whole event.

  ## Cost is not emitted

  Nous computes cost in `Nous.Usage.cost/2` against a pricing table, but no
  core runtime event carries money. Cost must be derived from the five token
  measurements here plus your own rates. Mind that providers disagree about
  cache accounting: Anthropic reports cache counters *outside* `input_tokens`,
  Gemini folds them *inside*.

  ## Cardinality

  Every Nous event carries `trace_id`, `agent_run_id`, `parent_agent_run_id`
  and `tool_call_id` — random hex per run or call. None is read here.
  `messages`, `response`, `arguments`, `result` and `reason` are payloads or
  arbitrary terms and are likewise never read.

  `agent_name` and `model_name` are bounded by the code in most deployments
  but not by their type. Both are capped by `:max_series` and can be switched
  off. An application that builds agents per request or per user **must** set
  `agent_tag: false`.

  `finish_reason` is taken verbatim from the provider, so it varies in both
  spelling and type across providers; it is normalized to a closed set here
  rather than tagged raw.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:agent_tag` — tag by agent name, default `true`
    * `:model_tag` — tag by model name, default `true`
    * `:max_series` — cardinality cap per metric, default `1_000`
    * `:additional_tags` — extra tag specs for the model metrics
  """

  use Caliper.Integration, name: :nous, requires: Nous.Telemetry, prefix: [:nous]

  @kinds [:error, :throw, :exit]

  # Closed sets from `Nous.Telemetry`'s own documentation.
  @outcomes [
    :executed,
    :invalid_arguments,
    :collapsed,
    :hook_denied,
    :hook_stage_failed,
    :approval_rejected,
    :not_found,
    :timeout,
    :crashed
  ]
  @approvals [:not_required, :approved, :edited, :rejected]
  @severities [:safe, :suspicious, :blocked]
  @guard_actions [:block, :warn, :log, :callback, :custom, :none]
  @finish_reasons ~w(stop length tool_calls content_filter error other)
  @unknown "unknown"

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:agent_tag, default: true, doc: "Tag metrics with the agent name.")
  option(:model_tag, default: true, doc: "Tag metrics with the model name.")
  option(:max_series, default: 1_000, doc: "Cardinality cap per metric.")
  option(:additional_tags, default: [], doc: "Extra tag specs for the model metrics.")

  # ---------------------------------------------------------------------------
  # Run lifecycle
  # ---------------------------------------------------------------------------

  event [:nous, :agent, :run, :stop] do
    tag(:model_provider, default: @unknown)
    tag(:fallback_used, values: [true, false], default: false)

    counter(:agent_runs,
      tags: run_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Agent runs that completed."
    )

    histogram(:agent_run_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: run_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Wall time of a whole agent run, including every model call and tool."
    )

    histogram(:agent_run_iterations,
      measure: :iterations,
      tags: run_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Loop iterations per run. A rising tail means agents are failing to converge."
    )

    histogram(:agent_run_requests,
      measure: :requests,
      tags: run_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Model requests per run."
    )

    histogram(:agent_run_tool_calls,
      measure: :tool_calls,
      tags: run_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool calls per run."
    )
  end

  # Fires for plain `{:error, reason}` returns too, with `kind: :error` and an
  # empty stacktrace — so this is the run failure rate, not a crash rate.
  event [:nous, :agent, :run, :exception] do
    tag(:model_provider, default: @unknown)
    tag(:kind, values: @kinds)

    counter(:agent_run_exceptions,
      tags: run_exception_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Agent runs that failed, including {:error, _} returns, not only crashes."
    )
  end

  # ---------------------------------------------------------------------------
  # Model requests — the core LLM metrics
  # ---------------------------------------------------------------------------

  event [:nous, :agent, :model, :stop] do
    tag(:model_provider, from: :active_model_provider, default: @unknown)
    tag(:fallback_used, values: [true, false], default: false)
    tag(:finish_reason, fun: &__MODULE__.finish_reason/1, values: @finish_reasons)

    counter(:model_requests,
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Model requests that completed."
    )

    histogram(:model_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time for one model request, after the fallback chain resolved."
    )

    # Present only on streamed requests that produced output, so it must not
    # share a metric with duration: a reporter drops an event whose
    # measurement key is missing.
    histogram(:model_time_to_first_token,
      measure: :time_to_first_token,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Latency to the first streamed token. Streamed requests only."
    )

    sum(:model_tokens_input,
      measure: :input_tokens,
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Prompt tokens."
    )

    sum(:model_tokens_output,
      measure: :output_tokens,
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Completion tokens."
    )

    sum(:model_tokens_cache_read,
      measure: :cache_read_input_tokens,
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Prompt tokens served from cache. The savings side of prompt caching."
    )

    sum(:model_tokens_cache_write,
      measure: :cache_creation_input_tokens,
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Prompt tokens written to cache. The cost side of prompt caching."
    )

    histogram(:model_tool_calls,
      measure: :tool_calls,
      tags: model_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool calls requested by one model response."
    )
  end

  event [:nous, :agent, :model, :exception] do
    tag(:model_provider, default: @unknown)
    tag(:kind, values: @kinds)

    counter(:model_exceptions,
      tags: model_exception_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Model requests that failed after the whole fallback chain was exhausted."
    )
  end

  # ---------------------------------------------------------------------------
  # Tools
  # ---------------------------------------------------------------------------

  # One event per logical tool call with a closed-set `outcome`. Failures are
  # outcomes here, never exceptions — which is why this is the tool success
  # signal rather than the exception counter below.
  event [:nous, :agent, :tool_call, :stop] do
    tag(:tool_name, default: @unknown)
    tag(:outcome, values: @outcomes, default: :executed)
    tag(:approval, values: @approvals, default: :not_required)

    counter(:tool_calls,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool calls by outcome. outcome!=executed is the tool failure rate."
    )

    histogram(:tool_call_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time for one logical tool call, including retries and approval waits."
    )
  end

  # Attempt-level, so retries multiply it. `will_retry` separates transient
  # failures from terminal ones. `kind` is deliberately not tagged: it is an
  # atom on the throw/exit/timeout paths but an exception struct module on the
  # raise path, so its domain is the set of exception modules in the whole
  # dependency tree.
  event [:nous, :tool, :execute, :exception] do
    tag(:tool_name, default: @unknown)
    tag(:will_retry, values: [true, false], default: false)

    counter(:tool_execute_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool attempts that failed. Counts every attempt, so retries multiply it."
    )
  end

  event [:nous, :tool, :timeout] do
    tag(:tool_name, default: @unknown)

    counter(:tool_timeouts,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Tool executions that hit their deadline."
    )
  end

  # ---------------------------------------------------------------------------
  # Degradation and capacity
  # ---------------------------------------------------------------------------

  event [:nous, :fallback, :activated] do
    tag(:failed_provider, default: @unknown)
    tag(:next_provider, default: @unknown)

    counter(:fallback_activations,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Promotions down the fallback chain. A rising rate means a provider is degrading."
    )
  end

  # Sticky per run, so this counts runs served off the primary model rather
  # than individual failures.
  event [:nous, :agent, :fallback, :used] do
    tag(:original_provider, default: @unknown)
    tag(:active_provider, default: @unknown)

    counter(:runs_on_fallback,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Runs served by a non-primary model. User-visible degradation."
    )
  end

  # The rate limiter failing open. Rare and alarming: requests are proceeding
  # unmetered.
  event [:nous, :rate_limiter, :unavailable] do
    counter(:rate_limiter_unavailable,
      measure: :count,
      doc: "Times the rate limiter was unreachable and requests proceeded unmetered."
    )
  end

  # ---------------------------------------------------------------------------
  # Input safety
  # ---------------------------------------------------------------------------

  event [:nous, :input_guard, :verdict] do
    tag(:severity, values: @severities, default: :safe)
    tag(:action, values: @guard_actions, default: :none)

    counter(:input_guard_verdicts,
      doc: "Input guard decisions. severity=blocked is the prompt-injection block rate."
    )

    histogram(:input_guard_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      doc: "Time spent evaluating input guard strategies, on the request path."
    )
  end

  # ---------------------------------------------------------------------------
  # Tag sets
  # ---------------------------------------------------------------------------

  # Block-level `tag` declarations already apply to every metric in their
  # block, so these carry only the extras. Repeating one would emit its label
  # twice.
  @doc false
  def run_tags(opts), do: names(opts)

  @doc false
  def run_exception_tags(opts), do: names(opts)

  @doc false
  def model_tags(opts),
    do: names(opts, :active_model_name) ++ Keyword.fetch!(opts, :additional_tags)

  @doc false
  def model_exception_tags(opts), do: names(opts)

  # `agent_name` and `model_name` are bounded by the code in a normal
  # deployment and unbounded in one that mints agents per request, so both are
  # optional and both are capped.
  #
  # The model span reports the model that actually served the request, which
  # differs from the configured one whenever a fallback fired.
  defp names(opts, model_key \\ :model_name) do
    agent =
      if Keyword.fetch!(opts, :agent_tag),
        do: [agent: [from: :agent_name, default: @unknown]],
        else: []

    model =
      if Keyword.fetch!(opts, :model_tag),
        do: [model: [from: model_key, default: @unknown]],
        else: []

    agent ++ model
  end

  # ---------------------------------------------------------------------------
  # Derived tags
  # ---------------------------------------------------------------------------

  # Taken verbatim from the provider, so it arrives as a string from one and an
  # atom from another, with provider-specific spellings. Normalized to a closed
  # set; anything unrecognized becomes "other" rather than a new series.
  @doc false
  def finish_reason(%{finish_reason: reason}), do: normalize_finish(reason)
  def finish_reason(_metadata), do: "other"

  defp normalize_finish(reason) when is_atom(reason) and not is_nil(reason),
    do: normalize_finish(Atom.to_string(reason))

  defp normalize_finish(reason) when is_binary(reason) do
    case reason do
      "stop" -> "stop"
      "end_turn" -> "stop"
      "length" -> "length"
      "max_tokens" -> "length"
      "tool_calls" -> "tool_calls"
      "tool_use" -> "tool_calls"
      "content_filter" -> "content_filter"
      "error" -> "error"
      _ -> "other"
    end
  end

  defp normalize_finish(_reason), do: "other"
end
