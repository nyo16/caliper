defmodule Caliper.OverheadTest do
  @moduledoc """
  Structural guarantees of the observe path.

  These are the properties `bench/observe.exs` exists to quantify, asserted
  without measuring time: a benchmark tells you how fast the hot path is today,
  a structural test tells you when someone has put an ETS lookup, an allocation
  or an unbounded series back into it.
  """

  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  require Caliper.Plan

  defmodule Reporter do
    @moduledoc false
    use Caliper, otp_app: :caliper

    # Every tag enumerated: dense slab, arithmetic index, no ETS.
    counter(:dense_hits, doc: "Dense hits", tags: [method: ~w(GET POST), status: [200, 500]])

    # Open domain: one ETS index row per distinct tag tuple.
    counter(:sparse_hits, doc: "Sparse hits", tags: [:route])

    counter(:capped_hits, doc: "Capped hits", tags: [:route], max_series: 8)
  end

  setup do
    start_supervised!(Reporter)
    :ok
  end

  defp index_tab, do: Caliper.Plan.plan(Caliper.Plan.fetch!(Reporter), :index_tab)

  defp metric_id(name), do: Caliper.Plan.by_name(Caliper.Plan.fetch!(Reporter), name).id

  defp index_rows(name) do
    id = metric_id(name)
    :ets.select_count(index_tab(), [{{{id, :_}, :_}, [], [true]}])
  end

  # A tail-recursive loop, not `Enum.each/2` over a range: the point of the
  # allocation assertions below is that *nothing* in the loop allocates, and a
  # comprehension would build a list to be discarded.
  defp record(_handle, 0), do: :ok

  defp record(handle, n) do
    Caliper.inc(handle)
    record(handle, n - 1)
  end

  defp minor_gcs do
    {:garbage_collection, info} = :erlang.process_info(self(), :garbage_collection)
    Keyword.fetch!(info, :minor_gcs)
  end

  # Counts `:ets` calls made while `fun` runs. BIF call tracing is exact: a
  # single `lookup_element` shows up here. `fun` runs in a child process
  # because a process cannot be its own tracer.
  defp ets_calls(fun) do
    parent = self()
    :erlang.trace_pattern({:ets, :_, :_}, true, [:local])

    pid =
      spawn(fn ->
        receive do
          :go -> :ok
        end

        fun.()
        send(parent, :traced_done)
      end)

    :erlang.trace(pid, true, [:call])
    send(pid, :go)

    receive do
      :traced_done -> :ok
    after
      30_000 -> flunk("traced workload did not finish")
    end

    :erlang.trace_pattern({:ets, :_, :_}, false, [:local])
    drain_trace(0)
  end

  # Trace messages are produced by the traced process, so give in-flight ones a
  # window to arrive rather than racing the workload's completion message.
  defp drain_trace(n) do
    receive do
      {:trace, _pid, :call, _mfa} -> drain_trace(n + 1)
    after
      20 -> n
    end
  end

  describe "handles" do
    test "recording through a handle performs no ETS lookup at all" do
      handle = Reporter.dense_hits(method: "GET", status: 200)

      assert ets_calls(fn -> record(handle, 10_000) end) == 0

      # Control: the same work addressed by name does go through the index, so
      # the trace harness above is measuring something real.
      assert ets_calls(fn -> Caliper.inc(Reporter, :sparse_hits, route: "/control") end) > 0
    end

    test "a million handle writes leave the index table untouched" do
      handle = Reporter.dense_hits(method: "POST", status: 500)

      before = :ets.info(index_tab(), :size)
      record(handle, 1_000_000)

      assert :ets.info(index_tab(), :size) == before
      assert scrape() =~ ~s(caliper_dense_hits_total{method="POST",status="500"} 1000000)
    end

    test "a tight loop of handle writes triggers no garbage collection" do
      handle = Reporter.dense_hits(method: "GET", status: 500)

      :erlang.garbage_collect(self())
      before = minor_gcs()
      record(handle, 1_000_000)
      after_gcs = minor_gcs()

      assert after_gcs == before,
             "handle writes allocated: #{after_gcs - before} minor GCs over 1M records"
    end
  end

  describe "dense metrics" do
    test "create no rows in the sparse index table, ever" do
      assert :ets.info(index_tab(), :size) == 0

      for method <- ~w(GET POST), status <- [200, 500], _ <- 1..100 do
        Caliper.inc(Reporter, :dense_hits, method: method, status: status)
      end

      assert :ets.info(index_tab(), :size) == 0
      assert index_rows(:dense_hits) == 0
    end

    test "fold out-of-domain values into the overflow series instead of growing" do
      for i <- 1..50, do: Caliper.inc(Reporter, :dense_hits, method: "TRACE#{i}", status: 999)

      assert :ets.info(index_tab(), :size) == 0
      assert scrape() =~ ~s(caliper_dense_hits_total{method="__other__",status="__other__"} 50)
    end
  end

  describe "sparse metrics" do
    test "create exactly one index row per distinct tag tuple" do
      for i <- 1..200, _ <- 1..5, do: Caliper.inc(Reporter, :sparse_hits, route: "/r/#{i}")

      assert index_rows(:sparse_hits) == 200
    end

    test "stop at max_series + 1 rows, the extra being the overflow series" do
      log =
        capture_log(fn ->
          for i <- 1..50, do: Caliper.inc(Reporter, :capped_hits, route: "/c/#{i}")
        end)

      assert log =~ "cardinality cap"
      assert index_rows(:capped_hits) == 9

      out = scrape()
      assert out =~ ~s(caliper_capped_hits_total{route="/c/1"} 1)
      assert out =~ ~s(caliper_capped_hits_total{route="/c/8"} 1)
      refute out =~ ~s(caliper_capped_hits_total{route="/c/9"})

      # Nothing is dropped: the 42 over-cap samples are merged, not discarded.
      assert out =~ ~s(caliper_capped_hits_total{route="__other__"} 42)
    end
  end

  defp scrape, do: Reporter |> Caliper.scrape() |> IO.iodata_to_binary()
end
