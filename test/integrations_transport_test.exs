defmodule Caliper.IntegrationsTransportTest do
  @moduledoc """
  The gRPC, Kafka and Pub/Sub integrations.

  Each test pins a trap found by reading the upstream source, because those
  are the parts that silently produce wrong numbers rather than failing:
  statuses buried inside a result tuple, keys that are absent on success, an
  event that fires per wire send rather than per message.
  """

  use ExUnit.Case, async: false

  @ms :erlang.convert_time_unit(1, :millisecond, :native)

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.GRPC)
    integration(Caliper.Integrations.Brod)

    integration(Caliper.Integrations.PubsubGrpc,
      topics: ["orders"],
      subscriptions: ["orders-worker"],
      poll_rate: 60_000
    )
  end

  setup do
    start_supervised!(Reporter)
    :ok
  end

  defp scrape, do: Reporter |> Caliper.scrape() |> IO.iodata_to_binary()

  # Every series is prefixed with the reporter's otp_app, so the tests name
  # metrics the way they appear rather than the way they are declared.
  defp lines(prefix) do
    scrape()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, "caliper_" <> prefix))
  end

  defp value(prefix) do
    case lines(prefix) do
      [] -> nil
      [line | _] -> line |> String.split(" ") |> List.last() |> String.to_integer()
    end
  end

  # ---------------------------------------------------------------------------
  # gRPC
  # ---------------------------------------------------------------------------

  describe "gRPC client RPCs" do
    test "service and method come out of the stream struct, not metadata" do
      :telemetry.execute(
        [:grpc, :client, :rpc, :stop],
        %{duration: 5 * @ms},
        %{
          stream: %{
            service_name: "helloworld.Greeter",
            method_name: "SayHello",
            grpc_type: :unary
          },
          result: {:ok, :response}
        }
      )

      assert value(~s(grpc_rpcs_total{service="helloworld.Greeter",method="SayHello")) == 1
    end

    test "an RPCError's integer status becomes a name" do
      for status <- [5, 14] do
        :telemetry.execute(
          [:grpc, :client, :rpc, :stop],
          %{duration: @ms},
          %{
            stream: %{service_name: "s", method_name: "m", grpc_type: :unary},
            result: {:error, %{__struct__: GRPC.RPCError, status: status, message: "x"}}
          }
        )
      end

      out = scrape()
      assert out =~ ~s(status="not_found")
      assert out =~ ~s(status="unavailable")
    end

    # `GRPC.Status.code_name/1` has no fallback clause and raises outside
    # 0..16, so the integration must not delegate to it.
    test "a status code outside the canonical range folds to unknown" do
      :telemetry.execute(
        [:grpc, :client, :rpc, :stop],
        %{duration: @ms},
        %{
          stream: %{service_name: "s", method_name: "m", grpc_type: :unary},
          result: {:error, %{__struct__: GRPC.RPCError, status: 99, message: "x"}}
        }
      )

      assert scrape() =~ ~s(status="unknown")
    end

    # A streaming call's `:stop` fires at setup and its result is the stream
    # struct, matching neither `{:ok, _}` nor `{:error, _}`.
    test "a streaming call reports stream rather than inventing a success" do
      :telemetry.execute(
        [:grpc, :client, :rpc, :stop],
        %{duration: @ms},
        %{
          stream: %{service_name: "s", method_name: "m", grpc_type: :server_stream},
          result: %{__struct__: GRPC.Client.Stream, service_name: "s"}
        }
      )

      out = scrape()
      assert out =~ ~s(status="stream")
      assert out =~ ~s(grpc_type="server_stream")
    end

    # The adapters only set these when something went wrong; their absence is
    # the success signal.
    test "failure attribution is absent on success and present on failure" do
      :telemetry.execute(
        [:grpc, :client, :rpc, :stop],
        %{duration: @ms},
        %{stream: %{service_name: "s", method_name: "ok", grpc_type: :unary}, result: {:ok, 1}}
      )

      :telemetry.execute(
        [:grpc, :client, :rpc, :stop],
        %{duration: @ms},
        %{
          stream: %{service_name: "s", method_name: "bad", grpc_type: :unary},
          result: {:error, %{__struct__: GRPC.RPCError, status: 14, message: "x"}},
          failure_stage: :local_pre_send,
          failure_reason: :connection_unavailable
        }
      )

      out = scrape()
      assert out =~ ~s(failure_stage="none")
      assert out =~ ~s(failure_stage="local_pre_send")
    end

    test "a legacy emitter with no result in metadata does not crash the handler" do
      # `grpc_core`'s dead `client_rpc_stop/2` publishes `%{stream: stream}`
      # and nothing else.
      :telemetry.execute(
        [:grpc, :client, :rpc, :stop],
        %{duration: @ms},
        %{stream: %{service_name: "s", method_name: "m", grpc_type: :unary}}
      )

      assert value(~s(grpc_rpcs_total{service="s",method="m")) == 1
    end

    test "transport reconnects are distinguishable from first connects" do
      :telemetry.execute([:grpc, :client, :transport, :connected], %{generation: 1}, %{
        adapter: GRPC.Client.Adapters.Mint,
        reconnect: false
      })

      :telemetry.execute([:grpc, :client, :transport, :connected], %{generation: 2}, %{
        adapter: GRPC.Client.Adapters.Mint,
        reconnect: true
      })

      assert value(~s(grpc_transport_connections_total{adapter="mint",reconnect="true")) == 1
      assert value(~s(grpc_transport_connections_total{adapter="mint",reconnect="false")) == 1
    end

    test "resolved address count is read from metadata, not measurements" do
      :telemetry.execute([:grpc, :client, :resolve, :stop], %{duration: @ms}, %{
        target: "dns://example.com:50051",
        address_count: 3
      })

      assert value("grpc_resolved_addresses") == 3
    end
  end

  # ---------------------------------------------------------------------------
  # brod
  # ---------------------------------------------------------------------------

  describe "brod produce" do
    test "messages are summed from the batch, not counted per event" do
      for _ <- 1..3 do
        :telemetry.execute([:brod, :produce_request_sent], %{count: 50, bytes: 4_096}, %{
          topic: "orders",
          partition: 0
        })
      end

      # Three wire sends carrying fifty messages each.
      assert value(~s(kafka_produce_requests_total{topic="orders")) == 3
      assert value(~s(kafka_messages_total{topic="orders")) == 150
      assert value(~s(kafka_produce_bytes_total{topic="orders")) == 12_288
    end

    # Partition would multiply every series by the partition count, so it is
    # declared on the event but kept off the metrics unless asked for.
    test "partition is not a label by default" do
      :telemetry.execute([:brod, :produce_request_sent], %{count: 1, bytes: 10}, %{
        topic: "orders",
        partition: 7
      })

      assert scrape() =~ ~s(partition="all")
      refute scrape() =~ ~s(partition="7")
    end

    test "polling a client that is not running reports no series rather than crashing" do
      assert Caliper.Integrations.Brod.client_connections([:no_such_client]) == [
               {[client: "no_such_client", state: :connected], 0},
               {[client: "no_such_client", state: :dead], 0}
             ]

      assert Caliper.Integrations.Brod.client_up([:no_such_client]) ==
               [{[client: "no_such_client"], 0}]
    end

    test "an empty client list polls nothing at all" do
      assert Caliper.Integrations.Brod.client_connections([]) == []
      assert Caliper.Integrations.Brod.client_up([]) == []
    end
  end

  # ---------------------------------------------------------------------------
  # pubsub_grpc
  # ---------------------------------------------------------------------------

  describe "pubsub_grpc requests" do
    test "a successful publish counts messages from metadata" do
      :telemetry.execute([:pubsub_grpc, :request, :stop], %{duration: 3 * @ms}, %{
        operation: :publish,
        project_id: "p",
        topic_id: "orders",
        message_count: 25,
        result: :ok
      })

      assert value(
               ~s(pubsub_messages_published_total{operation="publish",status="ok",error_code="none")
             ) == 25

      assert scrape() =~ ~s(topic="orders")
    end

    test "an error code from the struct becomes a bounded label" do
      :telemetry.execute([:pubsub_grpc, :request, :stop], %{duration: @ms}, %{
        operation: :pull,
        project_id: "p",
        subscription_id: "orders-worker",
        result: {:error, :unavailable}
      })

      out = scrape()
      assert out =~ ~s(error_code="unavailable")
      assert out =~ ~s(status="error")
    end

    # A topic the user did not declare must not mint a series.
    test "an undeclared topic folds into __other__" do
      :telemetry.execute([:pubsub_grpc, :request, :stop], %{duration: @ms}, %{
        operation: :publish,
        project_id: "p",
        topic_id: "a-topic-nobody-declared",
        message_count: 1,
        result: :ok
      })

      out = scrape()
      assert out =~ ~s(topic="__other__")
      refute out =~ "a-topic-nobody-declared"
    end

    # A rejected argument produces a full span with no I/O in it. It is
    # recorded rather than filtered, because the count is the signal that
    # calling code is wrong — and `error_code` is what separates it from real
    # latency at query time.
    test "a validation failure is recorded and separable by error_code" do
      :telemetry.execute([:pubsub_grpc, :request, :stop], %{duration: 2_000 * @ms}, %{
        operation: :publish,
        project_id: "p",
        topic_id: "orders",
        message_count: 0,
        result: {:error, :validation_error}
      })

      assert value(
               ~s(pubsub_requests_total{operation="publish",status="error",error_code="validation_error")
             ) ==
               1

      # Present in the histogram, and carrying the label a query excludes on.
      counts =
        lines("pubsub_request_duration_milliseconds_count")
        |> Enum.filter(&String.contains?(&1, ~s(error_code="validation_error")))

      assert counts != [], "the validation rejection was not recorded at all"
    end

    test "auth fetches are tagged by source and are not a per-request count" do
      :telemetry.execute([:pubsub_grpc, :auth, :stop], %{duration: 40 * @ms}, %{
        source: :gcloud,
        result: :ok
      })

      assert value(~s(pubsub_auth_fetches_total{source="gcloud")) == 1
    end

    test "pool polling reports nothing when the pool is absent" do
      assert Caliper.Integrations.PubsubGrpc.pool_in_flight(:no_such_pool) == []

      health = Caliper.Integrations.PubsubGrpc.pool_health(:no_such_pool)
      assert length(health) == 4
      assert Enum.all?(health, fn {_tags, v} -> v == 0 end)
    end
  end
end
