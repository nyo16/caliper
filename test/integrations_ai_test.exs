defmodule Caliper.IntegrationsAITest do
  @moduledoc """
  The three LLM integrations, driven by real `:telemetry` events shaped exactly
  as the upstream libraries emit them.

  Each payload here was transcribed from the emitting source, not from docs —
  including the parts that are easy to get wrong: token counts living in
  metadata rather than measurements, `nil` usage when a provider reports
  nothing, and LangChain returning `{:error, _}` on `:stop` instead of raising.
  """
  use ExUnit.Case, async: false

  @ms :erlang.convert_time_unit(1, :millisecond, :native)

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    integration(Caliper.Integrations.ReqLLM)
    integration(Caliper.Integrations.LangChain)
    integration(Caliper.Integrations.Nous)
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

  # A metric whose tags all have declared domains is stored densely, so every
  # combination is exposed from the first scrape, most of them at zero. These
  # helpers ask the question the tests actually mean.
  defp nonzero(prefix) do
    prefix |> lines() |> Enum.reject(&String.ends_with?(&1, " 0"))
  end

  defp labelled(prefix, fragment) do
    prefix |> lines() |> Enum.filter(&String.contains?(&1, fragment))
  end

  # Counters render as integers, histogram sums as floats.
  defp value(line) do
    raw = line |> String.split(" ") |> List.last()

    case Float.parse(raw) do
      {float, ""} -> float
      _ -> raw |> String.to_integer() |> :erlang.float()
    end
  end

  # ---------------------------------------------------------------------------
  # req_llm
  # ---------------------------------------------------------------------------

  describe "req_llm" do
    # `%LLMDB.Model{}` is a struct; the integration must read `model.id`, not
    # the struct, or every distinct struct becomes a series.
    defp req_llm_meta(overrides \\ %{}) do
      Map.merge(
        %{
          request_id: "#{System.unique_integer([:positive])}",
          operation: :chat,
          mode: :sync,
          provider: :anthropic,
          model: %{id: "claude-sonnet-4", __struct__: FakeModel},
          transport: :req,
          http_status: 200,
          finish_reason: :stop,
          usage: %{
            input_tokens: 1200,
            output_tokens: 340,
            total_tokens: 1540,
            cache_read_tokens: 900,
            cache_write_tokens: 100,
            reasoning_tokens: 55,
            total_cost: 0.004_275,
            input_includes_cached: false
          }
        },
        overrides
      )
    end

    test "token counts are read out of metadata, not measurements" do
      :telemetry.execute(
        [:req_llm, :request, :stop],
        %{duration: 420 * @ms, system_time: System.system_time()},
        req_llm_meta()
      )

      input = lines("caliper_req_llm_tokens_input_total")
      assert [line] = input
      assert line =~ ~s(provider="anthropic")
      assert line =~ ~s(model="claude-sonnet-4")
      assert value(line) == 1200.0

      assert [out] = lines("caliper_req_llm_tokens_output_total")
      assert value(out) == 340.0

      assert [cache] = lines("caliper_req_llm_tokens_cache_read_total")
      assert value(cache) == 900.0
    end

    # Sub-cent costs are the normal case. Stored as integers, they would
    # truncate to zero without `sum_scale`.
    test "a fractional USD cost survives the integer store" do
      for _ <- 1..4 do
        :telemetry.execute(
          [:req_llm, :request, :stop],
          %{duration: 10 * @ms},
          req_llm_meta()
        )
      end

      assert [line] = lines("caliper_req_llm_cost_usd_total")
      assert_in_delta value(line), 0.0171, 0.000_001
    end

    # "the provider reported nothing" and "zero tokens" are different facts.
    test "a provider that reports no usage records nothing rather than zero" do
      :telemetry.execute(
        [:req_llm, :request, :stop],
        %{duration: 10 * @ms},
        req_llm_meta(%{usage: nil})
      )

      assert lines("caliper_req_llm_tokens_input_total") == []
      # The request itself is still counted.
      assert [_] = lines("caliper_req_llm_requests_total")
    end

    test "time to first chunk is recorded for streams and skipped for sync calls" do
      :telemetry.execute(
        [:req_llm, :request, :stop],
        %{duration: 900 * @ms},
        req_llm_meta(%{
          mode: :stream,
          transport: :finch,
          streaming: %{first_chunk_at: 1, time_to_first_chunk: 120 * @ms}
        })
      )

      assert [line] = lines("caliper_req_llm_time_to_first_chunk_milliseconds_count")
      assert line =~ ~s(mode="stream")

      :telemetry.execute([:req_llm, :request, :stop], %{duration: 10 * @ms}, req_llm_meta())

      # Still one series: the synchronous call contributed nothing.
      assert [^line] = lines("caliper_req_llm_time_to_first_chunk_milliseconds_count")
    end

    # A transport failure carries no HTTP status at all.
    test "a transport error is classified rather than dropped" do
      :telemetry.execute(
        [:req_llm, :request, :exception],
        %{duration: 30_000 * @ms},
        req_llm_meta(%{http_status: nil, finish_reason: :error, error: %RuntimeError{}})
      )

      assert [line] = lines("caliper_req_llm_request_exceptions_total")
      assert line =~ ~s(status_class="none")

      :telemetry.execute(
        [:req_llm, :request, :exception],
        %{duration: 10 * @ms},
        req_llm_meta(%{http_status: 429})
      )

      assert Enum.any?(
               lines("caliper_req_llm_request_exceptions_total"),
               &(&1 =~ ~s(status_class="4xx"))
             )
    end

    test "retries are counted only when they happen" do
      assert lines("caliper_req_llm_request_retries_total") == []

      :telemetry.execute(
        [:req_llm, :request, :retry],
        %{duration: 50 * @ms},
        req_llm_meta(%{retry: %{attempt: 1, max_retries: 3, delay: 500}})
      )

      assert [line] = lines("caliper_req_llm_request_retries_total")
      assert value(line) == 1.0
    end

    test "no series carries the request id" do
      for i <- 1..25 do
        :telemetry.execute(
          [:req_llm, :request, :stop],
          %{duration: 10 * @ms},
          req_llm_meta(%{request_id: "req-#{i}"})
        )
      end

      assert [line] = lines("caliper_req_llm_requests_total")
      refute line =~ "req-"
      assert value(line) == 25.0
    end
  end

  # ---------------------------------------------------------------------------
  # LangChain
  # ---------------------------------------------------------------------------

  describe "langchain" do
    defp lc_meta(overrides \\ %{}) do
      Map.merge(
        %{
          model: "gpt-4o",
          provider: "openai",
          message_count: 4,
          tools_count: 2,
          output_type: "text",
          call_id: Base.encode16(:crypto.strong_rand_bytes(8)),
          result: {:ok, :message},
          token_usage: %{input: 800, output: 150, __struct__: FakeUsage}
        },
        overrides
      )
    end

    # The headline trap: an API failure returns {:error, _} on :stop and never
    # raises, so an exception-only error metric reports a perfect success rate
    # through a total outage.
    test "an {:error, _} result is counted as an error on :stop" do
      :telemetry.execute(
        [:langchain, :llm, :call, :stop],
        %{duration: 300 * @ms},
        lc_meta()
      )

      :telemetry.execute(
        [:langchain, :llm, :call, :stop],
        %{duration: 20 * @ms},
        lc_meta(%{
          result: {:error, %{__struct__: FakeError, message: "rate limited"}},
          token_usage: nil
        })
      )

      calls = nonzero("caliper_langchain_llm_calls_total")
      assert Enum.any?(calls, &(&1 =~ ~s(result="ok")))
      assert Enum.any?(calls, &(&1 =~ ~s(result="error")))

      # And the exception counter stays empty, which is the point.
      assert nonzero("caliper_langchain_llm_exceptions_total") == []
    end

    test "token usage comes off the stop metadata and tolerates nil" do
      :telemetry.execute([:langchain, :llm, :call, :stop], %{duration: 10 * @ms}, lc_meta())

      assert [line] = lines("caliper_langchain_llm_tokens_input_total")
      assert value(line) == 800.0

      :telemetry.execute(
        [:langchain, :llm, :call, :stop],
        %{duration: 10 * @ms},
        lc_meta(%{token_usage: nil})
      )

      assert [^line] = lines("caliper_langchain_llm_tokens_input_total")
    end

    test "time to first token is its own metric" do
      :telemetry.execute(
        [:langchain, :llm, :stream, :first_token],
        %{duration: 180 * @ms, system_time: System.system_time()},
        %{model: "gpt-4o", provider: "openai"}
      )

      assert [line] = lines("caliper_langchain_llm_time_to_first_token_milliseconds_count")
      assert value(line) == 1.0
    end

    test "chain runs are counted once per run, not per turn" do
      :telemetry.execute(
        [:langchain, :chain, :execute, :stop],
        %{duration: 4_000 * @ms},
        %{
          chain_type: "llm_chain",
          mode: "default",
          message_count: 9,
          tools_count: 2,
          result: {:ok, :chain},
          token_usage: %{input: 2400, output: 600, __struct__: FakeUsage}
        }
      )

      assert [runs] = lines("caliper_langchain_chain_runs_total")
      assert value(runs) == 1.0

      assert [tokens] = lines("caliper_langchain_chain_tokens_count")
      assert value(tokens) == 1.0
    end

    test "tool calls are tagged by name and the call id never appears" do
      for id <- 1..12 do
        :telemetry.execute(
          [:langchain, :tool, :call, :stop],
          %{duration: 15 * @ms},
          %{
            tool_name: "search",
            tool_call_id: "call_#{id}",
            async: false,
            arguments: %{"q" => "secret user query #{id}"},
            result: {:ok, :done}
          }
        )
      end

      assert [line] = lines("caliper_langchain_tool_calls_total")
      assert line =~ ~s(tool_name="search")
      refute line =~ "call_"
      refute line =~ "secret"
      assert value(line) == 12.0
    end
  end

  # ---------------------------------------------------------------------------
  # nous
  # ---------------------------------------------------------------------------

  describe "nous" do
    defp nous_model_meta(overrides \\ %{}) do
      Map.merge(
        %{
          agent_name: "researcher",
          model_provider: :anthropic,
          model_name: "claude-sonnet-4",
          active_model_provider: :anthropic,
          active_model_name: "claude-sonnet-4",
          fallback_used: false,
          finish_reason: "end_turn",
          trace_id: Base.encode16(:crypto.strong_rand_bytes(16)),
          agent_run_id: Base.encode16(:crypto.strong_rand_bytes(8)),
          response: %{content: "a long model response"},
          requested_tool_calls: []
        },
        overrides
      )
    end

    defp nous_model_measurements(overrides \\ %{}) do
      Map.merge(
        %{
          duration: 850 * @ms,
          input_tokens: 2_000,
          output_tokens: 400,
          total_tokens: 2_400,
          cache_creation_input_tokens: 150,
          cache_read_input_tokens: 1_800,
          tool_calls: 1
        },
        overrides
      )
    end

    test "all five token counters are measurements on model.stop" do
      :telemetry.execute(
        [:nous, :agent, :model, :stop],
        nous_model_measurements(),
        nous_model_meta()
      )

      assert [input] = lines("caliper_nous_model_tokens_input_total")
      assert value(input) == 2000.0
      assert [out] = lines("caliper_nous_model_tokens_output_total")
      assert value(out) == 400.0
      assert [read] = lines("caliper_nous_model_tokens_cache_read_total")
      assert value(read) == 1800.0
      assert [write] = lines("caliper_nous_model_tokens_cache_write_total")
      assert value(write) == 150.0
    end

    # The key is absent on non-streamed requests. Bundled with duration it
    # would drop the whole event.
    test "time to first token is skipped when the request was not streamed" do
      :telemetry.execute(
        [:nous, :agent, :model, :stop],
        nous_model_measurements(),
        nous_model_meta()
      )

      assert lines("caliper_nous_model_time_to_first_token_milliseconds_count") == []
      # The duration histogram still recorded.
      assert [_] = lines("caliper_nous_model_duration_milliseconds_count")

      :telemetry.execute(
        [:nous, :agent, :model, :stop],
        nous_model_measurements(%{time_to_first_token: 210 * @ms}),
        nous_model_meta()
      )

      assert [ttft] = lines("caliper_nous_model_time_to_first_token_milliseconds_count")
      assert value(ttft) == 1.0
    end

    # Providers disagree on both spelling and type.
    test "finish reasons from different providers normalize to one domain" do
      for reason <- ["end_turn", :stop, "max_tokens", :tool_use, "weird_new_thing"] do
        :telemetry.execute(
          [:nous, :agent, :model, :stop],
          nous_model_measurements(),
          nous_model_meta(%{finish_reason: reason})
        )
      end

      reasons =
        "caliper_nous_model_requests_total"
        |> nonzero()
        |> Enum.map(fn line -> Regex.run(~r/finish_reason="([^"]+)"/, line) |> List.last() end)
        |> Enum.sort()

      # "end_turn" and :stop are the same outcome spelled two ways by two
      # providers, and collapse to one series.
      assert reasons == ["length", "other", "stop", "tool_calls"]
    end

    test "tool outcomes use the closed set, and failures are outcomes not exceptions" do
      for outcome <- [:executed, :executed, :timeout, :hook_denied] do
        :telemetry.execute(
          [:nous, :agent, :tool_call, :stop],
          %{duration: 25 * @ms},
          %{
            tool_name: "web_search",
            outcome: outcome,
            approval: :not_required,
            result: %{"body" => "payload that must not be tagged"},
            tool_call_id: "tc_#{System.unique_integer([:positive])}"
          }
        )
      end

      calls = nonzero("caliper_nous_tool_calls_total")
      assert length(calls) == 3
      refute Enum.any?(lines("caliper_nous_tool_calls_total"), &(&1 =~ "tc_"))
      refute Enum.any?(lines("caliper_nous_tool_calls_total"), &(&1 =~ "payload"))

      assert [executed] = labelled("caliper_nous_tool_calls_total", ~s(outcome="executed"))
      assert value(executed) == 2.0
    end

    test "run rollups and fallback degradation" do
      :telemetry.execute(
        [:nous, :agent, :run, :stop],
        %{
          duration: 12_000 * @ms,
          total_tokens: 5_000,
          input_tokens: 4_000,
          output_tokens: 1_000,
          tool_calls: 3,
          requests: 4,
          iterations: 4
        },
        %{
          agent_name: "researcher",
          model_provider: :anthropic,
          model_name: "claude-sonnet-4",
          active_model_provider: :openai,
          active_model_name: "gpt-4o",
          fallback_used: true
        }
      )

      assert [runs] = lines("caliper_nous_agent_runs_total")
      assert runs =~ ~s(fallback_used="true")

      assert [iterations] = lines("caliper_nous_agent_run_iterations_sum")
      assert value(iterations) == 4.0

      :telemetry.execute(
        [:nous, :fallback, :activated],
        %{system_time: System.system_time()},
        %{
          failed_provider: :anthropic,
          failed_model: "claude-sonnet-4",
          next_provider: :openai,
          next_model: "gpt-4o",
          reason: %{__struct__: FakeError, body: "overloaded"}
        }
      )

      assert [fb] = lines("caliper_nous_fallback_activations_total")
      assert fb =~ ~s(failed_provider="anthropic")
      assert fb =~ ~s(next_provider="openai")
      refute fb =~ "overloaded"
    end

    test "a run that returned {:error, _} is counted as a failed run" do
      :telemetry.execute(
        [:nous, :agent, :run, :exception],
        %{duration: 500 * @ms},
        %{
          agent_name: "researcher",
          model_provider: :anthropic,
          model_name: "claude-sonnet-4",
          kind: :error,
          reason: {:api_error, "a long provider body"},
          stacktrace: []
        }
      )

      assert [line] = lines("caliper_nous_agent_run_exceptions_total")
      assert line =~ ~s(kind="error")
      refute line =~ "provider body"
    end

    test "input guard verdicts and the rate limiter failing open" do
      :telemetry.execute(
        [:nous, :input_guard, :verdict],
        %{duration: 3 * @ms, strategies: 4, dropped: 0},
        %{
          agent_name: "researcher",
          severity: :blocked,
          aggregation: :max,
          fail_closed: true,
          action: :block
        }
      )

      assert [line] = nonzero("caliper_nous_input_guard_verdicts_total")
      assert line =~ ~s(severity="blocked")
      assert line =~ ~s(action="block")
      assert value(line) == 1.0

      :telemetry.execute(
        [:nous, :rate_limiter, :unavailable],
        %{count: 1},
        %{agent_name: "researcher"}
      )

      assert [rl] = lines("caliper_nous_rate_limiter_unavailable_total")
      assert value(rl) == 1.0
    end

    test "high-volume events the integration does not attach to record nothing" do
      # Per-hook, per-strategy and per-iteration events fire tens of times per
      # request; attaching to them is the cardinality and volume mistake this
      # integration exists to avoid.
      for _ <- 1..50 do
        :telemetry.execute([:nous, :agent, :iteration, :stop], %{duration: @ms}, %{
          agent_name: "researcher",
          iteration: 1,
          tool_calls: 0,
          needs_response: true
        })

        :telemetry.execute([:nous, :hook, :execute, :stop], %{duration: @ms}, %{
          event: :pre_tool_use,
          hook_name: "audit",
          hook_type: :blocking,
          result: :ok
        })

        :telemetry.execute(
          [:nous, :provider, :request, :stop],
          %{duration: @ms, input_tokens: 10},
          %{
            provider: :anthropic,
            model_name: "claude-sonnet-4",
            has_tool_calls: false
          }
        )
      end

      body = scrape()
      refute body =~ "iteration"
      refute body =~ "hook"
      # The provider span would double-count the model span's tokens.
      refute body =~ "caliper_nous_provider_"
    end
  end
end
