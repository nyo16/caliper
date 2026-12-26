defmodule Caliper.Integrations.Broadway do
  @moduledoc """
  Pipeline metrics from Broadway's `[:broadway, *]` telemetry events.

      integration Caliper.Integrations.Broadway
      integration Caliper.Integrations.Broadway, batch_key_tag: true

  ## The per-message events are deliberately not attached

  Broadway emits two levels of processor telemetry. `[:broadway, :processor,
  :start | :stop]` fires **once per demand chunk** — the group of messages a
  processor pulled from its producer, `max_demand - min_demand` by default.
  `[:broadway, :processor, :message, :start | :stop | :exception]` fires **once
  per message**, and its metadata carries the `%Broadway.Message{}` itself, i.e.
  the payload.

  A pipeline exists to move volume: at 10K msg/s the per-message triple is 30K
  telemetry dispatches a second before anything is aggregated. The counts they
  would give are already available on `[:broadway, :processor, :stop]`, whose
  metadata holds the chunk's result lists — so `processor_messages` and
  `processor_failed_messages` here are list lengths read once per chunk, for
  roughly `1/chunk_size` of the cost.

  There is no option to turn the per-message events on. Anyone who needs
  per-message latency wants a trace, not a metric, and should attach their own
  handler with a sampling decision in it.

  ## What a failure looks like

  Broadway has **no `:exception` event for `:processor`, `:batcher` or
  `:batch_processor`** — only the per-message span and `handle_failed` have one.
  A `handle_message/3` that raises is reported as a message in
  `failed_messages`, so `processor_failed_messages` counts raised *and*
  explicitly-failed messages alike. That is the failure SLI for the pipeline.

  `handle_failed/2` is the last stop before messages are acked as failed. If it
  raises, those messages are lost with no other signal, which is why
  `handle_failed_exceptions` is its own metric and worth alerting on at any
  non-zero rate. Note that `handle_failed` events fire only when the optional
  callback is implemented — failure totals must come from the message lists, not
  from these counters.

  ## Cardinality

  `pipeline` (the `:topology_name`) and `processor`/`batcher` keys are closed by
  the pipeline's own configuration, so they are safe. Three metadata keys are
  not and are never tagged here:

    * `:batch_key` — user-controlled (`Broadway.Message.put_batch_key/2` is
      documented with `user_id` and email address as examples). Available only
      behind `:batch_key_tag`, capped by `:max_series`.
    * `:producer` and `:config` — carry the producer's full option list, which
      routinely holds credentials.
    * `:name`/`:index` — one series per stage process, multiplying every metric
      by the stage `concurrency` (default `System.schedulers_online()`) to answer
      a question (skew between identical stages) that a metric cannot answer
      well anyway.

  `[:broadway, :topology, :init]` is not attached for the same reason: its only
  metadata is `:config` and a pid.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:batch_key_tag` — add the unbounded `batch_key` to batch metrics,
      default `false`
    * `:max_series` — cardinality cap per metric, default `200`
  """

  use Caliper.Integration, name: :broadway, requires: Broadway, prefix: [:broadway]

  @triggers [:size, :timeout, :flush]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:batch_key_tag, default: false, doc: "Tag batch metrics by the user's batch key.")
  option(:max_series, default: 200, doc: "Cardinality cap per metric.")

  event [:broadway, :processor, :stop] do
    tag(:pipeline, from: :topology_name)
    tag(:processor, from: :processor_key)

    histogram(:processor_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc:
        "Time a processor spent on one demand chunk: prepare_messages/2 plus every handle_message/3 in it."
    )

    # Throughput without the per-message event: the chunk's own result lists.
    # Messages forwarded to a batcher are counted again by `batch_messages`,
    # which is the batching stage's own throughput, not a double count of this
    # one.
    sum(:processor_messages,
      measure: &__MODULE__.processed/2,
      unit: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages a processor handled successfully."
    )

    sum(:processor_failed_messages,
      measure: &__MODULE__.failed/2,
      unit: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages that failed in a processor, whether handle_message/3 raised or failed them."
    )
  end

  event [:broadway, :batcher, :stop] do
    tag(:pipeline, from: :topology_name)
    tag(:batcher, from: :batcher_key)

    histogram(:batcher_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time a batcher spent grouping incoming messages into batches."
    )
  end

  event [:broadway, :batch_processor, :stop] do
    tag(:pipeline, from: :topology_name)
    tag(:batcher, from: [:batch_info, :batcher])

    # `:trigger` separates full batches from ones flushed early. A pipeline
    # whose batches are nearly all `:timeout`-triggered is under-fed, and that
    # shows up as a different duration and size distribution, not just a
    # different count — so it is shared by every metric on this event.
    tag(:trigger, from: [:batch_info, :trigger], values: @triggers)

    histogram(:batch_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      tags: batch_key_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time handle_batch/4 spent on one batch."
    )

    histogram(:batch_size,
      measure: &__MODULE__.batch_size/2,
      unit: :count,
      tags: batch_key_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages per batch, as reported by the batch info."
    )

    sum(:batch_messages,
      measure: &__MODULE__.batch_successful/2,
      unit: :count,
      tags: batch_key_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages a batch processor handled successfully."
    )

    sum(:batch_failed_messages,
      measure: &__MODULE__.failed/2,
      unit: :count,
      tags: batch_key_tags(opts),
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages that failed in a batch processor."
    )
  end

  event [:broadway, :handle_failed, :stop] do
    # This event carries no `:topology_name`; the implementing module is the
    # only identity it reports.
    tag(:module)

    counter(:handle_failed,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "handle_failed/2 invocations that returned."
    )

    sum(:handle_failed_messages,
      measure: &__MODULE__.message_count/2,
      unit: :count,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Messages passed to handle_failed/2 before being acknowledged as failed."
    )

    histogram(:handle_failed_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in handle_failed/2."
    )
  end

  event [:broadway, :handle_failed, :exception] do
    tag(:module)
    tag(:kind, values: [:error, :exit, :throw])

    counter(:handle_failed_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "handle_failed/2 invocations that raised; their messages are lost without this signal."
    )
  end

  # ---------------------------------------------------------------------------
  # Measurements
  # ---------------------------------------------------------------------------

  @doc """
  Successful messages in one processor demand chunk.

  The processor `:stop` event splits its successes by what happens to them next
  — acknowledged here, or forwarded to a batcher — and a pipeline uses one or
  the other, never both for the same message.
  """
  @spec processed(map(), map()) :: non_neg_integer()
  def processed(_measurements, %{
        successful_messages_to_ack: ack,
        successful_messages_to_forward: forward
      }),
      do: length(ack) + length(forward)

  def processed(_measurements, _metadata), do: 0

  @doc "Failed messages reported by a processor or batch processor."
  @spec failed(map(), map()) :: non_neg_integer()
  def failed(_measurements, %{failed_messages: messages}), do: length(messages)
  def failed(_measurements, _metadata), do: 0

  @doc "Successful messages in one batch."
  @spec batch_successful(map(), map()) :: non_neg_integer()
  def batch_successful(_measurements, %{successful_messages: messages}), do: length(messages)
  def batch_successful(_measurements, _metadata), do: 0

  @doc "Messages in one batch, from the batch info Broadway already counted."
  @spec batch_size(map(), map()) :: non_neg_integer()
  def batch_size(_measurements, %{batch_info: %{size: size}}) when is_integer(size), do: size
  def batch_size(_measurements, _metadata), do: 0

  @doc "Messages handed to `handle_failed/2`."
  @spec message_count(map(), map()) :: non_neg_integer()
  def message_count(_measurements, %{messages: messages}), do: length(messages)
  def message_count(_measurements, _metadata), do: 0

  # Resolved once, at boot. The batch key is whatever the pipeline put on the
  # message, so it is opt-in and capped rather than merely capped.
  defp batch_key_tags(opts) do
    if Keyword.fetch!(opts, :batch_key_tag) do
      [batch_key: [from: [:batch_info, :batch_key], default: "none"]]
    else
      []
    end
  end
end
