defmodule Caliper.IntegrationsPipelineTest do
  use ExUnit.Case, async: false

  @ms :erlang.convert_time_unit(1, :millisecond, :native)
  @ack {Broadway.NoopAcknowledger, nil, nil}

  defmodule Cleanup do
    @moduledoc false
    def run, do: :ok
  end

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.Broadway)
    integration(Caliper.Integrations.Absinthe)
    integration(Caliper.Integrations.Quantum)
  end

  setup do
    start_supervised!(Reporter)
    :ok
  end

  defp scrape, do: Reporter |> Caliper.scrape() |> IO.iodata_to_binary()

  defp lines(prefix) do
    scrape()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, prefix))
  end

  defp value(line) do
    [_, v] = Regex.run(~r/ ([0-9.e+-]+)$/, line)
    if String.contains?(v, "."), do: String.to_float(v), else: String.to_integer(v)
  end

  # Only this reporter's handlers; the suite starts others in the same VM.
  defp handlers(event) do
    for %{id: {Caliper.Handler, Reporter, _} = id} <- :telemetry.list_handlers(event), do: id
  end

  defp messages(n), do: for(i <- 1..n//1, do: %Broadway.Message{data: i, acknowledger: @ack})

  # ---------------------------------------------------------------------------
  # Broadway
  # ---------------------------------------------------------------------------

  describe "Broadway" do
    test "the per-message events are not attached, and no option can attach them" do
      for phase <- [:start, :stop, :exception] do
        assert handlers([:broadway, :processor, :message, phase]) == []
      end

      # The chunk-level event, which carries the same counts, is.
      assert handlers([:broadway, :processor, :stop]) != []

      # And no option turns them on: every declared option, off its default.
      events =
        [batch_key_tag: true, duration_unit: :second, max_series: 10]
        |> Caliper.Integrations.Broadway.__caliper_metrics__()
        |> Enum.map(& &1.event)
        |> Enum.uniq()

      refute Enum.any?(events, &match?([:broadway, :processor, :message | _], &1))
      assert [:broadway, :processor, :stop] in events
    end

    test "processor throughput is read from the message lists on the chunk event" do
      :telemetry.execute(
        [:broadway, :processor, :stop],
        %{duration: 9 * @ms},
        %{
          topology_name: MyPipeline,
          name: :"MyPipeline.Broadway.Processor_default_0",
          processor_key: :default,
          index: 0,
          successful_messages_to_ack: messages(4),
          successful_messages_to_forward: messages(2),
          failed_messages: messages(1),
          telemetry_span_context: make_ref()
        }
      )

      out = scrape()
      tags = ~s({pipeline="MyPipeline",processor="default"})

      # Six messages, one telemetry dispatch.
      assert out =~ "caliper_broadway_processor_messages_total#{tags} 6"
      assert out =~ "caliper_broadway_processor_failed_messages_total#{tags} 1"

      [count] = lines("caliper_broadway_processor_duration_milliseconds_count#{tags}")
      assert value(count) == 1

      # Nothing from the per-message event's metadata leaks into a label.
      refute out =~ "index="
      refute out =~ "producer="
    end

    test "batch metrics are tagged by batcher and trigger, and never by the batch key" do
      :telemetry.execute(
        [:broadway, :batch_processor, :stop],
        %{duration: 20 * @ms},
        %{
          topology_name: MyPipeline,
          name: :"MyPipeline.Broadway.BatchProcessor_default",
          index: 0,
          successful_messages: messages(9),
          failed_messages: messages(1),
          batch_info: %Broadway.BatchInfo{
            batcher: :sqs,
            batch_key: "user:4821",
            partition: nil,
            size: 10,
            trigger: :size
          },
          telemetry_span_context: make_ref()
        }
      )

      out = scrape()
      tags = ~s({pipeline="MyPipeline",batcher="sqs",trigger="size"})

      assert out =~ "caliper_broadway_batch_messages_total#{tags} 9"
      assert out =~ "caliper_broadway_batch_failed_messages_total#{tags} 1"

      [size_sum] = lines("caliper_broadway_batch_size_sum#{tags}")
      assert value(size_sum) == 10

      refute out =~ "batch_key="
      refute out =~ "user:4821"
    end

    test "the batcher stage reports duration only, because its stop carries no messages" do
      :telemetry.execute(
        [:broadway, :batcher, :stop],
        %{duration: 3 * @ms},
        %{
          topology_name: MyPipeline,
          name: :"MyPipeline.Broadway.Batcher_sqs",
          batcher_key: :sqs,
          telemetry_span_context: make_ref()
        }
      )

      [count] =
        lines(~s(caliper_broadway_batcher_duration_milliseconds_count{pipeline="MyPipeline"))

      assert value(count) == 1
    end

    test "a raising handle_failed is counted apart from one that returns" do
      meta = %{
        module: MyPipeline,
        messages: messages(3),
        context: %{secret: "nope"},
        telemetry_span_context: make_ref()
      }

      :telemetry.execute([:broadway, :handle_failed, :stop], %{duration: 2 * @ms}, meta)

      :telemetry.execute(
        [:broadway, :handle_failed, :exception],
        %{duration: 1 * @ms},
        Map.merge(meta, %{kind: :error, reason: %RuntimeError{message: "boom"}, stacktrace: []})
      )

      out = scrape()

      assert out =~ ~s(caliper_broadway_handle_failed_total{module="MyPipeline"} 1)
      assert out =~ ~s(caliper_broadway_handle_failed_messages_total{module="MyPipeline"} 3)

      assert out =~
               ~s(caliper_broadway_handle_failed_exceptions_total{module="MyPipeline",kind="error"} 1)

      refute out =~ "nope"
    end
  end

  # ---------------------------------------------------------------------------
  # Absinthe
  # ---------------------------------------------------------------------------

  defp blueprint(opts) do
    operation =
      case Keyword.fetch(opts, :operation) do
        {:ok, {name, type}} ->
          [%Absinthe.Blueprint.Document.Operation{name: name, type: type, current: true}]

        :error ->
          []
      end

    %Absinthe.Blueprint{
      operations: operation,
      result: %{errors: Keyword.get(opts, :errors, [])}
    }
  end

  defp operation_stop(opts) do
    :telemetry.execute(
      [:absinthe, :execute, :operation, :stop],
      %{duration: Keyword.get(opts, :ms, 12) * @ms, end_time_mono: System.monotonic_time()},
      %{
        id: :erlang.unique_integer(),
        telemetry_span_context: :erlang.unique_integer(),
        blueprint: blueprint(opts),
        options: []
      }
    )
  end

  describe "Absinthe" do
    test "the per-field resolve event is unattached by default" do
      for phase <- [:start, :stop] do
        assert handlers([:absinthe, :resolve, :field, phase]) == []
      end

      assert handlers([:absinthe, :execute, :operation, :stop]) != []
    end

    test "operations are tagged by the bounded type and the client-supplied name" do
      operation_stop(operation: {"GetUser", :query}, ms: 12)
      operation_stop(operation: {"CreateOrder", :mutation}, ms: 30)
      operation_stop(operation: {nil, :query})

      out = scrape()

      assert out =~
               ~s(caliper_absinthe_operations_total{operation_type="query",operation_name="GetUser"} 1)

      assert out =~
               ~s(caliper_absinthe_operations_total{operation_type="mutation",operation_name="CreateOrder"} 1)

      # A document that names no operation is "anonymous", not a fresh series.
      assert out =~
               ~s(caliper_absinthe_operations_total{operation_type="query",operation_name="anonymous"} 1)

      [sum] =
        lines(~s(caliper_absinthe_operation_duration_milliseconds_sum{operation_type="mutation"))

      assert value(sum) == 30.0
    end

    test "response errors are counted even though the HTTP response is a 200" do
      operation_stop(operation: {"GetUser", :query}, errors: [%{message: "a"}, %{message: "b"}])

      assert scrape() =~
               ~s(caliper_absinthe_response_errors_total{operation_type="query",operation_name="GetUser"} 2)
    end

    test "an operation that raises emits no stop, so exceptions are their own family" do
      :telemetry.execute(
        [:absinthe, :execute, :operation, :exception],
        %{duration: 5 * @ms, end_time_mono: System.monotonic_time()},
        %{
          id: :erlang.unique_integer(),
          telemetry_span_context: :erlang.unique_integer(),
          blueprint: blueprint(operation: {"GetUser", :query}),
          options: [],
          kind: :error,
          reason: %RuntimeError{message: "boom"},
          stacktrace: []
        }
      )

      out = scrape()

      assert out =~
               ~s(caliper_absinthe_operation_exceptions_total{operation_type="query",kind="error"} 1)

      assert lines(~s(caliper_absinthe_operations_total{operation_type="query")) == []
    end

    test "an unparsed document still lands on a bounded series" do
      operation_stop([])

      assert scrape() =~
               ~s(caliper_absinthe_operations_total{operation_type="unknown",operation_name="unknown"} 1)
    end

    test "middleware batches are tagged by code, never by the batch config or data" do
      :telemetry.execute(
        [:absinthe, :middleware, :batch, :stop],
        %{duration: 8 * @ms, end_time_mono: System.monotonic_time()},
        %{
          id: :erlang.unique_integer(),
          telemetry_span_context: :erlang.unique_integer(),
          batch_fun: {MyApp.Loader, :load, %{tenant: "acme"}},
          batch_opts: [timeout: 5_000],
          batch_data: [1, 2, 3, 4],
          result: {{MyApp.Loader, :load}, %{}}
        }
      )

      out = scrape()
      tags = ~s({batch_module="MyApp.Loader",batch_function="load"})

      assert out =~ "caliper_absinthe_batch_items_total#{tags} 4"
      refute out =~ "acme"

      [count] = lines("caliper_absinthe_batch_duration_milliseconds_count#{tags}")
      assert value(count) == 1
    end

    test "batch timeouts are a counter, since the event carries no measurements" do
      :telemetry.execute(
        [:absinthe, :middleware, :batch, :timeout],
        %{},
        %{fn: "{MyApp.Loader, :load}", timeout: 5_000}
      )

      assert scrape() =~
               ~s(caliper_absinthe_batch_timeouts_total{batch_fun="{MyApp.Loader, :load}"} 1)
    end

    test "subscription publishes are timed without a blueprint-derived label" do
      :telemetry.execute(
        [:absinthe, :subscription, :publish, :stop],
        %{duration: 40 * @ms, end_time_mono: System.monotonic_time()},
        %{
          id: :erlang.unique_integer(),
          telemetry_span_context: :erlang.unique_integer(),
          blueprint: blueprint([]),
          options: []
        }
      )

      [sum] = lines("caliper_absinthe_subscription_publish_duration_milliseconds_sum")
      assert value(sum) == 40.0
    end
  end

  # ---------------------------------------------------------------------------
  # Quantum
  # ---------------------------------------------------------------------------

  defp quantum_job(opts) do
    %Quantum.Job{
      name: Keyword.get(opts, :name, make_ref()),
      task: Keyword.get(opts, :task, {Cleanup, :run, []}),
      run_strategy: Quantum.RunStrategy.Local,
      overlap: false,
      timezone: :utc,
      state: :active
    }
  end

  defp job_stop(opts) do
    :telemetry.execute(
      [:quantum, :job, :stop],
      %{duration: Keyword.get(opts, :ms, 50) * @ms, monotonic_time: System.monotonic_time()},
      %{
        job: quantum_job(opts),
        node: node(),
        scheduler: MyApp.Scheduler,
        result: :ok,
        telemetry_span_context: make_ref()
      }
    )
  end

  describe "Quantum" do
    test "an unnamed job is labelled by its task module, never by a reference" do
      job_stop([])
      job_stop([])

      out = scrape()

      assert out =~
               ~s(caliper_quantum_jobs_total{scheduler="MyApp.Scheduler",job="Caliper.IntegrationsPipelineTest.Cleanup"} 2)

      # `make_ref/0` is the default job name: a fresh reference per scheduler
      # boot, and a new series per deploy if it ever reached a label.
      refute out =~ "#Reference"
      refute out =~ "#Ref<"
    end

    test "a named job keeps its atom name and its duration" do
      job_stop(name: :nightly_report, ms: 50)

      tags = ~s({scheduler="MyApp.Scheduler",job="nightly_report"})
      out = scrape()

      assert out =~ "caliper_quantum_jobs_total#{tags} 1"

      [sum] = lines("caliper_quantum_job_duration_milliseconds_sum#{tags}")
      assert value(sum) == 50.0
    end

    test "a job whose task is a bare function collapses into one series" do
      job_stop(task: fn -> :ok end)

      assert scrape() =~
               ~s(caliper_quantum_jobs_total{scheduler="MyApp.Scheduler",job="anonymous"} 1)
    end

    test "failures are a separate family tagged by kind" do
      :telemetry.execute(
        [:quantum, :job, :exception],
        %{duration: 7 * @ms, monotonic_time: System.monotonic_time()},
        %{
          job: quantum_job(name: :nightly_report),
          node: node(),
          scheduler: MyApp.Scheduler,
          kind: :error,
          reason: %RuntimeError{message: "boom"},
          stacktrace: [],
          telemetry_span_context: make_ref()
        }
      )

      assert scrape() =~
               ~s(caliper_quantum_job_exceptions_total{scheduler="MyApp.Scheduler",job="nightly_report",kind="error"} 1)
    end

    test "add, update and delete are three events and one counter family" do
      for change <- [:add, :add, :update, :delete] do
        :telemetry.execute(
          [:quantum, :job, change],
          %{},
          %{job: quantum_job(name: :nightly_report), scheduler: MyApp.Scheduler}
        )
      end

      out = scrape()

      assert length(Regex.scan(~r/^# TYPE caliper_quantum_job_changes_total /m, out)) == 1

      assert out =~
               ~s(caliper_quantum_job_changes_total{scheduler="MyApp.Scheduler",change="add"} 2)

      assert out =~
               ~s(caliper_quantum_job_changes_total{scheduler="MyApp.Scheduler",change="update"} 1)

      assert out =~
               ~s(caliper_quantum_job_changes_total{scheduler="MyApp.Scheduler",change="delete"} 1)
    end
  end
end
