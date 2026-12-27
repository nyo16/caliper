defmodule CaliperTest do
  use ExUnit.Case, async: false

  alias Caliper.Test.Fixtures.Reporter

  setup do
    start_supervised!(Reporter)
    :ok
  end

  defp scrape, do: Reporter |> Caliper.scrape() |> IO.iodata_to_binary()

  # Exposition order is meaningful for histogram buckets, so this preserves it.
  defp lines(prefix) do
    scrape()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, prefix))
  end

  defp emit_request(opts \\ []) do
    ms = :erlang.convert_time_unit(1, :millisecond, :native)

    :telemetry.execute(
      [:demo, :http, :stop],
      %{duration: Keyword.get(opts, :ms, 1) * ms, resp_bytes: Keyword.get(opts, :bytes, 10)},
      %{
        method: Keyword.get(opts, :method, "GET"),
        conn: %{status: Keyword.get(opts, :status, 200)}
      }
    )
  end

  describe "telemetry-sourced metrics" do
    test "a counter counts, with tags taken from a nested metadata path" do
      :telemetry.execute([:demo, :http, :stop], %{duration: 1_000_000, resp_bytes: 120}, %{
        method: "GET",
        conn: %{status: 200}
      })

      :telemetry.execute([:demo, :http, :stop], %{duration: 2_000_000, resp_bytes: 50}, %{
        method: "POST",
        conn: %{status: 500}
      })

      assert [
               ~s(caliper_demo_requests_total{method="GET",status="200"} 1),
               ~s(caliper_demo_requests_total{method="POST",status="500"} 1)
             ] = Enum.sort(lines("caliper_demo_requests_total{"))
    end

    test "one event feeds every metric declared in its block" do
      :telemetry.execute([:demo, :http, :stop], %{duration: 5_000_000, resp_bytes: 321}, %{
        method: "GET",
        conn: %{status: 200}
      })

      out = scrape()

      assert out =~ ~s(caliper_demo_requests_total{method="GET",status="200"} 1)
      assert out =~ ~s(caliper_demo_response_bytes_total{method="GET",status="200"} 321)
      assert out =~ ~s(caliper_demo_duration_milliseconds_count{method="GET",status="200"} 1)
    end

    test "durations are converted at export, not at ingest" do
      ms = :erlang.convert_time_unit(1, :millisecond, :native)

      for _ <- 1..3 do
        :telemetry.execute([:demo, :http, :stop], %{duration: 7 * ms, resp_bytes: 1}, %{
          method: "GET",
          conn: %{status: 200}
        })
      end

      [sum_line] = lines("caliper_demo_duration_milliseconds_sum{")
      assert [_, value] = Regex.run(~r/\} ([0-9.]+)$/, sum_line)
      assert_in_delta String.to_float(value), 21.0, 0.001
    end

    test "sub-millisecond observations survive (peep rounds these to zero)" do
      us = :erlang.convert_time_unit(1, :microsecond, :native)

      for _ <- 1..100 do
        :telemetry.execute([:demo, :http, :stop], %{duration: 300 * us, resp_bytes: 1}, %{
          method: "GET",
          conn: %{status: 200}
        })
      end

      [sum_line] = lines("caliper_demo_duration_milliseconds_sum{")
      assert [_, value] = Regex.run(~r/\} ([0-9.]+)$/, sum_line)
      assert_in_delta String.to_float(value), 30.0, 0.5
    end
  end

  describe "histograms" do
    # Every histogram fixture here carries labels, which is why a stray space
    # in the *unlabelled* branch went unnoticed: it rendered
    # `caliper_payload_bytes_sum  55550.0`. Prometheus tolerates the double
    # space; OpenMetrics parsers reject the line.
    test "an unlabelled histogram separates name from value with one space" do
      for n <- [50, 500, 5_000], do: Caliper.observe(Reporter, :payload, n, [])

      all = String.split(scrape(), "\n")
      sum = Enum.find(all, &String.starts_with?(&1, "caliper_payload_bytes_sum"))
      count = Enum.find(all, &String.starts_with?(&1, "caliper_payload_bytes_count"))

      assert sum =~ ~r/^caliper_payload_bytes_sum \d/
      assert count =~ ~r/^caliper_payload_bytes_count \d/

      for line <- [sum, count] do
        refute line =~ "  ", "double space in exposition line: #{inspect(line)}"
      end
    end

    test "le ladder is cumulative, ends at +Inf and is stable across scrapes" do
      ms = :erlang.convert_time_unit(1, :millisecond, :native)

      for v <- [1, 5, 50, 500] do
        :telemetry.execute([:demo, :http, :stop], %{duration: v * ms, resp_bytes: 1}, %{
          method: "GET",
          conn: %{status: 200}
        })
      end

      first = lines("caliper_demo_duration_milliseconds_bucket{")
      assert length(first) > 1

      counts =
        Enum.map(first, fn line ->
          [_, n] = Regex.run(~r/\} (\d+)$/, line)
          String.to_integer(n)
        end)

      assert counts == Enum.sort(counts), "bucket counts must be monotonically non-decreasing"
      assert List.last(counts) == 4

      assert Enum.any?(first, &String.contains?(&1, ~s(le="+Inf")))

      le_values = fn ls -> Enum.map(ls, &Regex.run(~r/le="([^"]+)"/, &1)) end
      assert le_values.(first) == le_values.(lines("caliper_demo_duration_milliseconds_bucket{"))
    end

    test "explicit buckets are honoured verbatim" do
      Caliper.observe(Reporter, :payload, 500)
      Caliper.observe(Reporter, :payload, 5_000)

      ls = lines("caliper_payload_bytes_bucket")

      assert [
               ~s(caliper_payload_bytes_bucket{le="100.0"} 0),
               ~s(caliper_payload_bytes_bucket{le="1000.0"} 1),
               ~s(caliper_payload_bytes_bucket{le="10000.0"} 2),
               ~s(caliper_payload_bytes_bucket{le="+Inf"} 2)
             ] == ls
    end

    test "count equals the sum of the buckets" do
      for v <- 1..200, do: Caliper.observe(Reporter, :payload, v * 13)

      ls = lines("caliper_payload_bytes_bucket")
      [inf] = Enum.filter(ls, &String.contains?(&1, ~s(le="+Inf")))
      [_, inf_count] = Regex.run(~r/\} (\d+)$/, inf)

      [count_line] = lines("caliper_payload_bytes_count")
      [_, count] = Regex.run(~r/ (\d+)$/, count_line)

      assert inf_count == count
      assert String.to_integer(count) == 200
    end
  end

  describe "manual instrumentation" do
    test "generated accessors return a hoistable handle" do
      handle = Reporter.signups(plan: "pro")
      for _ <- 1..5, do: Caliper.inc(handle)

      assert [~s(caliper_signups_total{plan="pro"} 5)] =
               lines(~s(caliper_signups_total{plan="pro"))
    end

    test "by-name recording and the handle hit the same series" do
      Caliper.inc(Reporter, :signups, plan: "free")
      Caliper.inc(Reporter.signups(plan: "free"))

      assert [~s(caliper_signups_total{plan="free"} 2)] =
               lines(~s(caliper_signups_total{plan="free"))
    end

    test "a value outside a declared tag domain folds into the overflow series" do
      Caliper.inc(Reporter, :signups, plan: "enterprise")

      assert [~s(caliper_signups_total{plan="__other__"} 1)] =
               lines(~s(caliper_signups_total{plan="__other__"))
    end

    test "gauges hold the last value and can go down" do
      Caliper.set(Reporter, :temperature, 21)
      Caliper.set(Reporter, :temperature, 19)

      assert ["caliper_temperature_celsius 19.0"] = lines("caliper_temperature_celsius ")
    end
  end

  describe "polling" do
    test "polled gauges are written without a telemetry round trip" do
      Process.sleep(120)
      assert ["caliper_demo_uptime_seconds 42.0"] = lines("caliper_demo_uptime_seconds ")

      assert [
               ~s(caliper_demo_queue_depth{queue="default"} 7),
               ~s(caliper_demo_queue_depth{queue="mailers"} 7)
             ] = Enum.sort(lines("caliper_demo_queue_depth{"))
    end
  end

  describe "exposition format" do
    test "every metric family carries exactly one HELP and one TYPE line" do
      Caliper.inc(Reporter, :signups, plan: "pro")
      emit_request()
      out = scrape()

      names =
        Regex.scan(~r/^# TYPE (\S+) /m, out)
        |> Enum.map(&Enum.at(&1, 1))

      assert names == Enum.uniq(names)
      assert "caliper_signups_total" in names
      assert "caliper_demo_duration_milliseconds" in names
    end

    test "two declarations sharing a name export one family, not two" do
      start_supervised!(Caliper.Test.Fixtures.SharedNameReporter)

      :telemetry.execute([:shared, :job, :stop], %{}, %{state: :success})
      :telemetry.execute([:shared, :job, :exception], %{}, %{state: :failure})

      out =
        Caliper.Test.Fixtures.SharedNameReporter |> Caliper.scrape() |> IO.iodata_to_binary()

      assert length(Regex.scan(~r/^# TYPE caliper_jobs_processed_total /m, out)) == 1
      assert length(Regex.scan(~r/^# HELP caliper_jobs_processed_total /m, out)) == 1
      assert out =~ ~s(caliper_jobs_processed_total{state="success"} 1)
      assert out =~ ~s(caliper_jobs_processed_total{state="failure"} 1)
    end

    test "resource attributes are exported as target_info" do
      out = scrape()
      assert out =~ "# TYPE target_info gauge"
      assert out =~ ~s(service_name="caliper")
    end

    test "an unrepresentable histogram scale is rejected at registration" do
      # `log2(v) * 2^scale` overflows Int32 well before scale 28, which would
      # truncate `offset` on the wire and move the distribution to a different
      # magnitude — silently, because every other field still looks right.
      assert_raise ArgumentError, ~r/outside -10\.\.20/, fn ->
        Caliper.Histogram.compile([scale: 28, range: {1, 1000}], 1, :millisecond)
      end
    end

    test "unit and _total suffixes follow the OTel/Prometheus rules" do
      emit_request()
      Caliper.set(Reporter, :temperature, 21)
      out = scrape()

      # counter -> _total, histogram unit -> _milliseconds, no _total on histograms
      assert out =~ "# TYPE caliper_demo_requests_total counter"
      assert out =~ "# TYPE caliper_demo_duration_milliseconds histogram"
      assert out =~ "# TYPE caliper_temperature_celsius gauge"
      refute out =~ "caliper_demo_duration_milliseconds_total"
    end
  end
end
