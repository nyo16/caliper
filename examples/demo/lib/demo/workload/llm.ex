defmodule Demo.Workload.LLM do
  @moduledoc """
  Synthetic LLM traffic for the three AI integrations.

  Unlike `Demo.Workload.Upstream`, this does **not** call a real provider —
  that would need API keys, cost money and make the demo non-deterministic. It
  emits the `:telemetry` events `req_llm`, `langchain` and `nous` emit, with
  the payload shapes transcribed from each library's source, so the metrics,
  the dashboard panels and the OTLP export are exercised end to end.

  The shapes it is careful to reproduce, because they are the ones an
  integration gets wrong:

    * **Tokens live in metadata**, not measurements, for `req_llm` and
      `langchain`. Nous is the exception and puts them in measurements.
    * **A LangChain failure is `{:error, _}` on `:stop`**, not an exception,
      so the `result` tag has to carry it.
    * **`time_to_first_chunk` / `time_to_first_token` is absent** on
      non-streamed calls rather than zero.
    * Usage is **`nil`** for a provider that reports nothing.

  Output tokens are drawn log-normally, because real completion lengths are:
  mostly short, with a long tail of a model that would not stop talking. That
  tail is what makes the exponential histogram worth having.
  """

  use GenServer

  @interval 700

  @models [
    {:anthropic, "claude-sonnet-4", 3.0, 15.0},
    {:anthropic, "claude-haiku-4", 0.8, 4.0},
    {:openai, "gpt-4o", 2.5, 10.0},
    {:openai, "gpt-4o-mini", 0.15, 0.6},
    {:google, "gemini-2.0-flash", 0.1, 0.4}
  ]

  @tools ~w(web_search read_file run_tests summarize)

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    send(self(), :tick)
    {:ok, %{}}
  end

  @impl true
  def handle_info(:tick, state) do
    Process.send_after(self(), :tick, @interval)

    req_llm_call()
    langchain_call()
    nous_run()

    {:noreply, state}
  end

  # ---------------------------------------------------------------------------
  # req_llm
  # ---------------------------------------------------------------------------

  defp req_llm_call do
    {provider, model, _in_rate, _out_rate} = Enum.random(@models)
    stream? = :rand.uniform() < 0.6
    input = 400 + :rand.uniform(4_000)
    output = output_tokens()

    base = %{
      request_id: Integer.to_string(System.unique_integer([:positive, :monotonic])),
      operation: :chat,
      mode: if(stream?, do: :stream, else: :sync),
      provider: provider,
      # A struct in the real library; the integration reads `.id`.
      model: %{id: model},
      transport: if(stream?, do: :finch, else: :req),
      request_summary: %{message_count: 4, text_bytes: input * 4}
    }

    cond do
      # A transport failure carries no HTTP status at all.
      :rand.uniform() < 0.04 ->
        :telemetry.execute(
          [:req_llm, :request, :exception],
          %{duration: native(300 + :rand.uniform(900)), system_time: System.system_time()},
          Map.merge(base, %{http_status: nil, finish_reason: :error, usage: nil})
        )

      :rand.uniform() < 0.05 ->
        :telemetry.execute(
          [:req_llm, :request, :retry],
          %{duration: native(:rand.uniform(400)), system_time: System.system_time()},
          Map.merge(base, %{
            http_status: 429,
            retry: %{attempt: 1, next_attempt: 2, max_retries: 3, delay: 500}
          })
        )

      true ->
        duration = 200 + :rand.uniform(2_500) + output * 3

        streaming =
          if stream?,
            do: %{streaming: %{time_to_first_chunk: native(80 + :rand.uniform(400))}},
            else: %{}

        :telemetry.execute(
          [:req_llm, :request, :stop],
          %{duration: native(duration), system_time: System.system_time()},
          base
          |> Map.merge(%{
            http_status: 200,
            finish_reason: finish_reason(output),
            usage: req_llm_usage(provider, model, input, output)
          })
          |> Map.merge(streaming)
        )
    end
  end

  # Cost keys are absent entirely when the model has no pricing data, which is
  # why `cost_usd_total` counts only priced calls.
  defp req_llm_usage(provider, model, input, output) do
    {_, _, in_rate, out_rate} =
      Enum.find(@models, fn {p, m, _, _} -> p == provider and m == model end)

    cache_read = if :rand.uniform() < 0.4, do: div(input, 2), else: 0

    %{
      input_tokens: input,
      output_tokens: output,
      total_tokens: input + output,
      cache_read_tokens: cache_read,
      cache_write_tokens:
        if(cache_read == 0 and :rand.uniform() < 0.2, do: div(input, 3), else: 0),
      reasoning_tokens: if(:rand.uniform() < 0.3, do: :rand.uniform(500), else: 0),
      # Anthropic reports cache reads outside the input count, OpenAI inside.
      input_includes_cached: provider != :anthropic,
      total_cost: (input * in_rate + output * out_rate) / 1_000_000
    }
  end

  # ---------------------------------------------------------------------------
  # langchain
  # ---------------------------------------------------------------------------

  defp langchain_call do
    {provider, model, _, _} = Enum.random(@models)
    input = 300 + :rand.uniform(3_000)
    output = output_tokens()

    base = %{
      model: model,
      provider: Atom.to_string(provider),
      message_count: 3 + :rand.uniform(8),
      tools_count: 2,
      output_type: if(:rand.uniform() < 0.15, do: "json", else: "text"),
      call_id: Base.encode16(:crypto.strong_rand_bytes(8))
    }

    if :rand.uniform() < 0.07 do
      # The headline trap: an API failure is a normal return on `:stop`.
      :telemetry.execute(
        [:langchain, :llm, :call, :stop],
        %{duration: native(50 + :rand.uniform(300)), system_time: System.system_time()},
        Map.merge(base, %{result: {:error, :rate_limited}, token_usage: nil})
      )
    else
      if :rand.uniform() < 0.5 do
        :telemetry.execute(
          [:langchain, :llm, :stream, :first_token],
          %{duration: native(70 + :rand.uniform(350)), system_time: System.system_time()},
          %{model: model, provider: Atom.to_string(provider)}
        )
      end

      :telemetry.execute(
        [:langchain, :llm, :call, :stop],
        %{duration: native(300 + :rand.uniform(2_000)), system_time: System.system_time()},
        Map.merge(base, %{
          result: {:ok, :message},
          token_usage: %{input: input, output: output, raw: %{}}
        })
      )
    end

    langchain_tools()

    # One per `LLMChain.run/2`, carrying tokens summed across the run — which
    # is why it must never be added to the per-call metric.
    :telemetry.execute(
      [:langchain, :chain, :execute, :stop],
      %{duration: native(1_000 + :rand.uniform(6_000)), system_time: System.system_time()},
      %{
        chain_type: "llm_chain",
        mode: "default",
        message_count: 9,
        tools_count: 2,
        result: {:ok, :chain},
        token_usage: %{input: input * 2, output: output * 2, raw: %{}}
      }
    )
  end

  defp langchain_tools do
    for _ <- 1..:rand.uniform(3) do
      tool = Enum.random(@tools)
      meta = %{tool_name: tool, tool_call_id: "call_#{:rand.uniform(99_999)}", async: false}

      if :rand.uniform() < 0.08 do
        :telemetry.execute(
          [:langchain, :tool, :call, :exception],
          %{duration: native(:rand.uniform(200)), system_time: System.system_time()},
          Map.merge(meta, %{kind: :error})
        )
      else
        :telemetry.execute(
          [:langchain, :tool, :call, :stop],
          %{duration: native(10 + :rand.uniform(900)), system_time: System.system_time()},
          Map.merge(meta, %{result: {:ok, :done}})
        )
      end
    end
  end

  # ---------------------------------------------------------------------------
  # nous
  # ---------------------------------------------------------------------------

  defp nous_run do
    agent = Enum.random(~w(researcher coder reviewer))
    {provider, model, _, _} = Enum.random(@models)
    fallback? = :rand.uniform() < 0.08

    {active_provider, active_model} =
      if fallback?, do: {:openai, "gpt-4o-mini"}, else: {provider, model}

    iterations = 1 + :rand.uniform(4)

    for _ <- 1..iterations,
        do: nous_model(agent, provider, model, active_provider, active_model, fallback?)

    tool_calls = nous_tools()

    if fallback? do
      :telemetry.execute([:nous, :fallback, :activated], %{system_time: System.system_time()}, %{
        failed_provider: provider,
        failed_model: model,
        next_provider: active_provider,
        next_model: active_model,
        reason: :overloaded
      })

      :telemetry.execute(
        [:nous, :agent, :fallback, :used],
        %{system_time: System.system_time()},
        %{
          agent_name: agent,
          iteration: 1,
          original_provider: provider,
          original_model: model,
          active_provider: active_provider,
          active_model: active_model
        }
      )
    end

    nous_guard(agent)

    run_meta = %{
      agent_name: agent,
      model_provider: provider,
      model_name: model,
      active_model_provider: active_provider,
      active_model_name: active_model,
      fallback_used: fallback?
    }

    if :rand.uniform() < 0.05 do
      :telemetry.execute(
        [:nous, :agent, :run, :exception],
        %{duration: native(500 + :rand.uniform(3_000))},
        Map.merge(run_meta, %{kind: :error, reason: :tool_budget_exhausted, stacktrace: []})
      )
    else
      input = 1_000 + :rand.uniform(8_000)

      :telemetry.execute(
        [:nous, :agent, :run, :stop],
        %{
          duration: native(2_000 + :rand.uniform(20_000)),
          total_tokens: input + 900,
          input_tokens: input,
          output_tokens: 900,
          tool_calls: tool_calls,
          requests: iterations,
          iterations: iterations
        },
        run_meta
      )
    end
  end

  defp nous_model(agent, provider, model, active_provider, active_model, fallback?) do
    stream? = :rand.uniform() < 0.7
    input = 500 + :rand.uniform(5_000)
    output = output_tokens()
    cache_read = if :rand.uniform() < 0.5, do: div(input, 2), else: 0

    measurements = %{
      duration: native(300 + :rand.uniform(3_000) + output * 2),
      input_tokens: input,
      output_tokens: output,
      total_tokens: input + output,
      cache_creation_input_tokens: if(cache_read == 0, do: div(input, 4), else: 0),
      cache_read_input_tokens: cache_read,
      tool_calls: :rand.uniform(3) - 1
    }

    # Absent on non-streamed requests, which is exactly why it is its own
    # metric rather than a second measurement on the duration histogram.
    measurements =
      if stream?,
        do: Map.put(measurements, :time_to_first_token, native(60 + :rand.uniform(400))),
        else: measurements

    :telemetry.execute([:nous, :agent, :model, :stop], measurements, %{
      agent_name: agent,
      model_provider: provider,
      model_name: model,
      active_model_provider: active_provider,
      active_model_name: active_model,
      fallback_used: fallback?,
      # Deliberately provider-shaped: a string from one, an atom from another.
      finish_reason: Enum.random(["end_turn", :stop, "max_tokens", :tool_use]),
      response: %{content: "..."}
    })
  end

  defp nous_tools do
    n = :rand.uniform(4) - 1

    for _ <- 1..max(n, 1)//1 do
      tool = Enum.random(@tools)

      outcome =
        cond do
          :rand.uniform() < 0.05 -> :timeout
          :rand.uniform() < 0.05 -> :invalid_arguments
          :rand.uniform() < 0.03 -> :hook_denied
          true -> :executed
        end

      :telemetry.execute(
        [:nous, :agent, :tool_call, :stop],
        %{duration: native(20 + :rand.uniform(1_500))},
        %{
          tool_name: tool,
          outcome: outcome,
          approval: :not_required,
          tool_call_id: "tc_#{:rand.uniform(99_999)}",
          result: %{body: "..."}
        }
      )

      if outcome == :timeout do
        :telemetry.execute([:nous, :tool, :timeout], %{timeout: 30_000}, %{tool_name: tool})

        :telemetry.execute([:nous, :tool, :execute, :exception], %{duration: native(30_000)}, %{
          tool_name: tool,
          attempt: 1,
          will_retry: true,
          kind: :timeout,
          reason: :deadline
        })
      end
    end

    n
  end

  defp nous_guard(agent) do
    severity =
      cond do
        :rand.uniform() < 0.03 -> :blocked
        :rand.uniform() < 0.08 -> :suspicious
        true -> :safe
      end

    :telemetry.execute(
      [:nous, :input_guard, :verdict],
      %{duration: native(1 + :rand.uniform(9)), strategies: 4, dropped: 0},
      %{
        agent_name: agent,
        severity: severity,
        aggregation: :max,
        fail_closed: true,
        action: if(severity == :blocked, do: :block, else: :none)
      }
    )

    if :rand.uniform() < 0.01 do
      :telemetry.execute([:nous, :rate_limiter, :unavailable], %{count: 1}, %{agent_name: agent})
    end
  end

  # ---------------------------------------------------------------------------
  # Shapes
  # ---------------------------------------------------------------------------

  # Log-normal: mostly short completions, with a long tail. The tail is the
  # reason an exponential histogram beats a fixed ladder here.
  defp output_tokens do
    u = max(:rand.uniform(), 1.0e-9)
    v = :rand.uniform()
    z = :math.sqrt(-2 * :math.log(u)) * :math.cos(2 * :math.pi() * v)
    round(:math.exp(4.8 + 0.9 * z)) + 5
  end

  defp finish_reason(output) when output > 3_000, do: :length
  defp finish_reason(_output), do: Enum.random([:stop, :stop, :stop, :tool_calls])

  defp native(ms), do: :erlang.convert_time_unit(ms, :millisecond, :native)
end
