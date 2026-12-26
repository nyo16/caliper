defmodule Caliper.Sink.PubSub do
  @moduledoc """
  Publishes metrics to a Google Cloud Pub/Sub topic as OTLP protobuf, via
  [`pubsub_grpc`](https://hex.pm/packages/pubsub_grpc).

      sink Caliper.Sink.PubSub,
        project_id: "my-project",
        topic: "caliper-metrics",
        export_interval: 10_000

  ## Why Pub/Sub

  Same decoupling as `Caliper.Sink.Kafka`, without a broker to run: the
  application publishes and the collector subscribes, so a collector restart
  costs subscription backlog rather than data. On GCP it is usually the path
  that already exists, with retention and IAM handled by the platform.

  The OpenTelemetry Collector reads it with the `googlecloudpubsub` receiver:

      receivers:
        googlecloudpubsub:
          project: my-project
          subscription: projects/my-project/subscriptions/caliper-metrics
          encoding: otlp_proto_metric

  ## Authentication

  Handled entirely by `pubsub_grpc`: Goth in production
  (`config :pubsub_grpc, :goth, MyApp.Goth`), or the `gcloud` CLI for local
  development. This sink adds no credential handling of its own, so there is
  one place to configure and one place for it to go wrong.

  ## Message size

  Pub/Sub caps a publish request at 10 MiB. An export larger than
  `:max_message_bytes` is split into several messages, each a complete,
  independently decodable OTLP request.

  As with Kafka, splitting and `temporality: :delta` interact: the checkpoint
  covers the whole snapshot, so a later message failing means the earlier ones
  are published again next window and those deltas are counted twice. The
  default is `:cumulative`, where a resent reading is the same reading.

  ## Options

    * `:project_id` — GCP project, required. Falls back to the
      `GOOGLE_CLOUD_PROJECT` environment variable.
    * `:topic` — topic id, default `"caliper-metrics"`. Must already exist.
    * `:attributes` — extra Pub/Sub message attributes, merged over the
      defaults (`content-type`, `service.name`, `node`), which is what a
      subscription filter matches on.
    * `:timeout` — publish timeout in milliseconds, passed through.
    * `:pool` — `pubsub_grpc` connection pool name.
    * `:encoding` — `:otlp_proto` (default), `:otlp_json` or `:avro`. See
      `Caliper.Sink.Kafka` for what each costs; a collector reads the first
      two and not the third.
    * `:avro_framing` — `:ocf` (default), `:confluent` or `:raw`.
    * `:avro_schema_id` — schema id for `:confluent` framing, default 0.
    * `:max_message_bytes` — default 8_000_000, under Pub/Sub's 10 MiB cap.
    * `:export_interval` — milliseconds, default 10_000.
    * `:temporality` — `:cumulative` (default) or `:delta`.
    * `:histograms` — `:exponential` (default) or `:explicit`.
  """

  @behaviour Caliper.Sink

  alias Caliper.Sink.Push

  @impl Caliper.Sink
  def name, do: :pubsub

  @impl Caliper.Sink
  def capabilities,
    do: [:counter, :sum, :gauge, :histogram, :exponential_histogram, :delta, :cumulative]

  @impl Caliper.Sink
  def child_spec(reporter, opts), do: child_spec(Keyword.put(opts, :reporter, reporter))

  @doc """
  Child spec for supervising this sink directly, with `:reporter` in `opts`.
  """
  def child_spec(opts) do
    opts
    |> Keyword.merge(
      sink: :pubsub,
      suffix: PubSub,
      label: "PubSub",
      transport: __MODULE__.Transport
    )
    |> Push.child_spec()
  end

  @doc "Exports immediately. Useful in tests and on shutdown."
  def flush(reporter), do: Push.flush(reporter, PubSub)

  defmodule Transport do
    @moduledoc false
    # Publishes an OTLP request to a Pub/Sub topic with `pubsub_grpc`.

    @behaviour Caliper.Sink.Transport

    # `pubsub_grpc` is optional, so it is absent from a build that does not
    # use this sink. `publish/4` is reached only after `ensure_pubsub/0`
    # confirms the application started.
    @compile {:no_warn_undefined, PubsubGrpc}

    @default_topic "caliper-metrics"

    @impl true
    def init(opts) do
      with {:ok, project_id} <- project_id(opts),
           :ok <- ensure_pubsub() do
        {:ok,
         %{
           project_id: project_id,
           topic: Keyword.get(opts, :topic, @default_topic),
           attributes: attributes(opts),
           publish_opts: Keyword.take(opts, [:timeout, :pool]),
           max_bytes: Keyword.get(opts, :max_message_bytes, 8_000_000)
         }}
      end
    end

    @impl true
    def target(%{project_id: project, topic: topic}), do: "#{project}/#{topic}"

    @impl true
    def max_payload_bytes(%{max_bytes: max}), do: max

    @impl true
    def send(payload, state) do
      message = %{data: payload, attributes: state.attributes}

      case PubsubGrpc.publish(state.project_id, state.topic, [message], state.publish_opts) do
        {:ok, _response} ->
          :ok

        {:error, error} ->
          # The signature is the error's own classification, not its message:
          # `pubsub_grpc` puts the gRPC status and a reason atom on the struct
          # and the message may carry a request id, which would make every
          # failure look new and defeat fault collapsing.
          {:error, {:publish, signature(error)},
           "#{target(state)} publish failed: #{describe(error)}"}
      end
    catch
      # `pubsub_grpc` catches a Gun connection process exiting and converts it
      # to `{:error, %Error{code: :unavailable}}`, but any other exit — a pool
      # checkout timeout, the pool supervisor restarting — propagates to the
      # caller. Without this the sink dies and takes the delta checkpoint with
      # it, so the next export would emit the whole cumulative value as one
      # window.
      :exit, reason ->
        {:error, {:exit, exit_class(reason)},
         "#{target(state)} publisher unavailable: #{inspect(reason)}"}
    end

    defp exit_class(reason) when is_tuple(reason) and tuple_size(reason) > 0, do: elem(reason, 0)
    defp exit_class(reason), do: reason

    # `PubsubGrpc.Error` carries `code`, `message`, `details` and
    # `grpc_status`. `code` is a closed set of atoms and is stable across
    # attempts, which is exactly what a fault signature needs; `message` is
    # free-form server text and `details` is documented as
    # credentials-adjacent, so neither is read here.
    defp signature(%{code: code}) when not is_nil(code), do: code
    defp signature(%{grpc_status: status}) when not is_nil(status), do: {:grpc, status}
    defp signature(error) when is_struct(error), do: error.__struct__
    defp signature(error), do: error

    defp describe(%{message: message}) when is_binary(message), do: message
    defp describe(error), do: inspect(error)

    defp project_id(opts) do
      case Keyword.get(opts, :project_id) || System.get_env("GOOGLE_CLOUD_PROJECT") do
        nil ->
          {:error,
           "Caliper.Sink.PubSub needs :project_id (or the GOOGLE_CLOUD_PROJECT " <>
             "environment variable)."}

        project_id ->
          {:ok, project_id}
      end
    end

    # Attributes are what a subscription filter can match without decoding the
    # payload, so the defaults are the three a router would actually filter
    # on. Caller-supplied ones win.
    defp attributes(opts) do
      defaults = %{
        "content-type" => "application/x-protobuf",
        "otlp-signal" => "metrics",
        "node" => to_string(node())
      }

      opts
      |> Keyword.get(:attributes, %{})
      |> Map.new(fn {k, v} -> {to_string(k), to_string(v)} end)
      |> then(&Map.merge(defaults, &1))
    end

    defp ensure_pubsub do
      case Application.ensure_all_started(:pubsub_grpc) do
        {:ok, _} ->
          :ok

        {:error, reason} ->
          {:error,
           "Caliper.Sink.PubSub needs the :pubsub_grpc application. " <>
             "Add {:pubsub_grpc, \"~> 0.9\"} to your deps (#{inspect(reason)})."}
      end
    end
  end
end
