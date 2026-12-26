defmodule Caliper.Sink.OTLP do
  @moduledoc """
  Pushes metrics to an OpenTelemetry collector over OTLP/HTTP + protobuf.

      sink Caliper.Sink.OTLP,
        endpoint: "http://localhost:4318",
        export_interval: 10_000,
        temporality: :delta,
        compression: :gzip

  ## Why this exists

  OTLP metrics on the BEAM are still early. The official SDK is published as
  `opentelemetry_experimental` and says so: at 0.6.0 it implements Sum,
  LastValue and explicit histograms but no exponential-histogram aggregation,
  and its hot path `term_to_binary/1`s the attribute map per measurement and
  keeps state in a shared `set` without `write_concurrency`. Its lock-free
  generation counter for delta resets is a genuinely good idea, and Caliper
  borrows the shape of it. The community bridges (`otel_metric_exporter`,
  `otelot`, `otel_bridge`) translate `Telemetry.Metrics` definitions through
  generated protobuf structs; none support `ExponentialHistogram` yet either.

  Caliper stores distributions as base-2 exponential histograms already, so OTLP
  export is lossless and almost free: the dense `:atomics` array *is* the OTLP
  `offset + bucket_counts` representation.

  ## Temporality

  Storage is always cumulative — that is the only representation that survives a
  concurrent reader without locking writers. `temporality: :delta` is computed
  at the sink by subtracting the previous export, which is exactly what every
  OpenTelemetry SDK does internally, and keeps the subtraction off the hot path.

  Per the data model, delta windows tile: each point's `start_time_unix_nano` is
  the previous export's `time_unix_nano`. Cumulative windows nest: `start` is
  fixed at process start.

  ## Options

    * `:endpoint` — base URL; `/v1/metrics` is appended unless the URL already
      ends with it. Defaults to `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, then
      `OTEL_EXPORTER_OTLP_ENDPOINT`, then `http://localhost:4318`.
    * `:headers` — extra headers; merged with `OTEL_EXPORTER_OTLP_HEADERS`.
    * `:export_interval` — milliseconds, default 10_000.
    * `:temporality` — `:cumulative` (default, matching the OTel exporter
      specification) or `:delta`.
    * `:histograms` — `:exponential` (default) sends
      `ExponentialHistogram`, which is lossless and is what the dense `:atomics`
      array already holds. `:explicit` sends classic `le` buckets derived from
      the same data, for backends that cannot ingest exponential histograms —
      notably the OpenTelemetry Collector's `prometheus` text exporter, which
      drops them because the text exposition format cannot represent a native
      histogram.
    * `:compression` — `:gzip` (default), `:zstd` (OTP 28+), or `:none`.
    * `:timeout` — request timeout, default 10_000.
  """

  use GenServer

  require Logger

  @behaviour Caliper.Sink

  alias Caliper.Histogram
  alias Caliper.Metric
  alias Caliper.OTLP.Proto
  alias Caliper.Snapshot

  @profile :caliper_otlp

  @impl Caliper.Sink
  def name, do: :otlp

  @impl Caliper.Sink
  def capabilities,
    do: [:counter, :sum, :gauge, :histogram, :exponential_histogram, :delta, :cumulative]

  @impl Caliper.Sink
  def child_spec(reporter, opts) do
    Supervisor.child_spec(
      {__MODULE__, Keyword.put(opts, :reporter, reporter)},
      id: {__MODULE__, reporter}
    )
  end

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts,
      # One atom per reporter, at boot, derived from a module name already in
      # the supervision tree. `safe_concat/2` would raise on first boot.
      # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
      name: Module.concat(Keyword.fetch!(opts, :reporter), OTLP)
    )
  end

  @doc "Exports immediately. Useful in tests and on shutdown."
  # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
  def flush(reporter), do: GenServer.call(Module.concat(reporter, OTLP), :flush, 30_000)

  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)
    ensure_httpc()

    state = %{
      reporter: Keyword.fetch!(opts, :reporter),
      url: endpoint(opts),
      headers: headers(opts),
      interval: Keyword.get(opts, :export_interval, 10_000),
      temporality: Keyword.get(opts, :temporality, :cumulative),
      histograms: Keyword.get(opts, :histograms, :exponential),
      compression: Keyword.get(opts, :compression, :gzip),
      timeout: Keyword.get(opts, :timeout, 10_000),
      scope: {"caliper", Application.spec(:caliper, :vsn) |> to_string()},
      prev: %{},
      window_start: System.system_time(:nanosecond),
      fault: nil
    }

    schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_info(:export, state) do
    state = export(state)
    schedule(state)
    {:noreply, state}
  end

  @impl true
  def handle_call(:flush, _from, state) do
    state = export(state)
    {:reply, :ok, state}
  end

  @impl true
  def terminate(_reason, state) do
    export(state)
    :ok
  end

  defp schedule(%{interval: interval}), do: Process.send_after(self(), :export, interval)

  # ---------------------------------------------------------------------------
  # Export
  # ---------------------------------------------------------------------------

  defp export(state) do
    snapshot = Snapshot.take(state.reporter, sink: :otlp)
    {payload, prev} = encode(snapshot, state)

    case payload do
      [] ->
        commit(state, prev, snapshot.time_unix_nano)

      metrics ->
        body =
          state.scope
          |> then(&Proto.request(snapshot.resource, &1, metrics))
          |> IO.iodata_to_binary()

        result = send_payload(body, state)
        state = report(result, state)

        case result do
          :ok -> commit(state, prev, snapshot.time_unix_nano)
          {:error, _, _} -> state
        end
    end
  end

  # The delta checkpoint is the sink's only record of what the collector has
  # already seen, so it may only advance once the collector has it.
  #
  # Retaining it on failure is what makes a `:delta` sink lossless across an
  # outage: the next export diffs against the same `prev` and reuses the same
  # `window_start`, so the two windows merge into one wider window carrying the
  # sum of both. Delta windows must tile without gaps, and this is exactly that
  # — not a retry of the old payload, but a new one that subsumes it.
  #
  # Advancing it unconditionally would discard every increment in the failed
  # window permanently, because storage is cumulative and the next diff would
  # start from the reading the collector never received.
  #
  # Memory is unaffected by outage length: `prev` holds one entry per series
  # whatever happens, so there is no queue to bound and nothing to drop.
  defp commit(state, prev, time_unix_nano),
    do: %{state | prev: prev, window_start: time_unix_nano}

  # ---------------------------------------------------------------------------
  # Fault reporting
  # ---------------------------------------------------------------------------

  # A collector outage lasts minutes and the export loop runs every few
  # seconds, so logging each failure turns one incident into hundreds of
  # identical lines — and, with `Caliper.Integrations.Logger` attached, into a
  # warning rate that looks like an application problem. Identical consecutive
  # failures collapse into one line, a heartbeat while it persists, and a
  # recovery line carrying what was missed.
  @repeat_after :timer.minutes(5)

  defp report(:ok, %{fault: nil} = state), do: state

  defp report(:ok, %{fault: fault} = state) do
    Logger.info(
      "Caliper OTLP: #{state.url} recovered after #{fault.count} failed " <>
        "#{noun(fault.count)} over #{seconds_since(fault.since)}s"
    )

    %{state | fault: nil}
  end

  defp report({:error, signature, message}, %{fault: %{signature: signature} = fault} = state) do
    now = System.monotonic_time(:millisecond)
    fault = %{fault | count: fault.count + 1}

    if now - fault.last_logged >= @repeat_after do
      Logger.warning(
        "Caliper OTLP: #{message} (still failing: #{fault.count} " <>
          "#{noun(fault.count)} over #{seconds_since(fault.since)}s)"
      )

      %{state | fault: %{fault | last_logged: now}}
    else
      %{state | fault: fault}
    end
  end

  # Either the first failure or a different one: a 503 that becomes a timeout
  # is new information and must not be swallowed by the previous fault.
  defp report({:error, signature, message}, state) do
    Logger.warning("Caliper OTLP: " <> message)
    now = System.monotonic_time(:millisecond)

    %{state | fault: %{signature: signature, count: 1, since: now, last_logged: now}}
  end

  defp noun(1), do: "export"
  defp noun(_), do: "exports"

  defp seconds_since(start),
    do: div(System.monotonic_time(:millisecond) - start, 1_000)

  @doc false
  @spec encode(Snapshot.t(), map()) :: {[iodata()], map()}
  def encode(%Snapshot{} = snapshot, state) do
    temporality = Proto.temporality(state.temporality)
    now = snapshot.time_unix_nano

    start =
      case state.temporality do
        :delta -> state.window_start
        :cumulative -> snapshot.start_time_unix_nano
      end

    {metrics, prev} =
      snapshot
      |> Snapshot.by_metric()
      |> Enum.map_reduce(%{}, fn {metric, series}, prev ->
        {points, prev} =
          Enum.flat_map_reduce(series, prev, fn s, prev ->
            point(s.metric, s, start, now, state, prev)
          end)

        {wrap(metric, points, temporality), prev}
      end)

    {Enum.reject(metrics, &(&1 == :skip)), prev}
  end

  defp wrap(_metric, [], _temporality), do: :skip

  defp wrap(%Metric{kind: :gauge} = m, points, _temporality),
    do: Proto.metric_gauge(m.otlp_name, m.doc, m.otlp_unit, points)

  defp wrap(%Metric{kind: kind} = m, points, temporality) when kind in [:counter, :sum],
    do: Proto.metric_sum(m.otlp_name, m.doc, m.otlp_unit, points, temporality, m.monotonic)

  defp wrap(%Metric{kind: :histogram} = m, [{:explicit, _} | _] = points, temporality) do
    Proto.metric_histogram(
      m.otlp_name,
      m.doc,
      m.otlp_unit,
      Enum.map(points, &elem(&1, 1)),
      temporality
    )
  end

  defp wrap(%Metric{kind: :histogram} = m, [{:exponential, _} | _] = points, temporality) do
    Proto.metric_exp_histogram(
      m.otlp_name,
      m.doc,
      m.otlp_unit,
      Enum.map(points, &elem(&1, 1)),
      temporality
    )
  end

  # --- scalars ---------------------------------------------------------------

  defp point(%Metric{kind: :gauge} = m, s, _start, now, _state, prev) do
    {:scalar, value} = s.point
    {[gauge_point(s.attrs, now, value * m.scale)], prev}
  end

  defp point(%Metric{} = m, %{point: {:scalar, value}} = s, start, now, state, prev) do
    key = {m.id, s.tags}
    value = value * m.scale

    case state.temporality do
      :cumulative ->
        {[number_point(s.attrs, start, now, value)], Map.put(prev, key, value)}

      :delta ->
        delta = value - Map.get(state.prev, key, 0)
        prev = Map.put(prev, key, value)

        if delta == 0 and Map.has_key?(state.prev, key) do
          {[], prev}
        else
          {[number_point(s.attrs, start, now, delta)], prev}
        end
    end
  end

  # --- histograms ------------------------------------------------------------

  defp point(
         %Metric{kind: :histogram} = m,
         %{point: {:histogram, read}} = s,
         start,
         now,
         state,
         prev
       ) do
    key = {m.id, s.tags}
    current = scaled(read, m.scale)

    {emitted, stored} =
      case state.temporality do
        :cumulative -> {current, current}
        :delta -> {subtract(current, Map.get(state.prev, key)), current}
      end

    prev = Map.put(prev, key, stored)

    if emitted.count == 0 do
      {[], prev}
    else
      {[histogram_point(m, s.attrs, emitted, start, now, state.histograms)], prev}
    end
  end

  defp histogram_point(
         %Metric{hist: %Histogram.Exponential{}} = m,
         attrs,
         read,
         start,
         now,
         :exponential
       ) do
    {scale, offset, counts} = Histogram.otlp_buckets(read)
    _ = m
    {:exponential, Proto.exp_histogram_point(attrs, start, now, read, scale, offset, counts)}
  end

  # Either the metric declared explicit `le` boundaries, or the sink was asked
  # for explicit histograms. Both collapse the dense array onto a fixed ladder,
  # which is exactly what the Prometheus text sink does — same `le` values, so
  # the two sinks agree on the shape of the distribution.
  defp histogram_point(%Metric{} = m, attrs, read, start, now, _mode) do
    {bounds, counts} = explicit_view(read, m)
    {:explicit, Proto.histogram_point(attrs, start, now, read, bounds, counts)}
  end

  defp explicit_view(read, %Metric{}) do
    cumulative = Histogram.le_buckets(read, 1)

    {bounds, counts, _} =
      Enum.reduce(cumulative, {[], [], 0}, fn
        {:infinity, total}, {bounds, counts, running} ->
          {bounds, [total - running | counts], total}

        {bound, total}, {bounds, counts, running} ->
          {[bound | bounds], [total - running | counts], total}
      end)

    {Enum.reverse(bounds), Enum.reverse(counts)}
  end

  defp scaled(read, 1), do: read

  defp scaled(read, scale) do
    %{
      read
      | sum: read.sum * scale,
        min: read.min && read.min * scale,
        max: read.max && read.max * scale
    }
  end

  defp subtract(current, nil), do: current

  defp subtract(current, previous) do
    %{
      current
      | count: current.count - previous.count,
        sum: current.sum - previous.sum,
        zero_count: current.zero_count - previous.zero_count,
        negative_count: current.negative_count - previous.negative_count,
        underflow: current.underflow - previous.underflow,
        overflow: current.overflow - previous.overflow,
        buckets: subtract_lists(current.buckets, previous.buckets)
    }
  end

  defp subtract_lists(a, b), do: Enum.zip_with(a, b, &-/2)

  defp number_point(attrs, start, now, value) when is_integer(value),
    do: Proto.number_point_int(attrs, start, now, value)

  defp number_point(attrs, start, now, value),
    do: Proto.number_point_double(attrs, start, now, value)

  defp gauge_point(attrs, now, value) when is_integer(value),
    do: Proto.number_point_int(attrs, 0, now, value)

  defp gauge_point(attrs, now, value), do: Proto.number_point_double(attrs, 0, now, value)

  # ---------------------------------------------------------------------------
  # Transport
  # ---------------------------------------------------------------------------

  defp send_payload(body, state) do
    {encoded, headers} = compress(body, state.compression, state.headers)

    request =
      {String.to_charlist(state.url),
       Enum.map(headers, fn {k, v} -> {String.to_charlist(k), String.to_charlist(v)} end),
       ~c"application/x-protobuf", encoded}

    case :httpc.request(
           :post,
           request,
           [{:timeout, state.timeout}],
           [{:body_format, :binary}],
           @profile
         ) do
      {:ok, {{_, status, _}, _headers, response}} when status in 200..299 ->
        case Proto.partial_success(response) do
          {0, _} ->
            :ok

          {rejected, message} ->
            {:error, {:rejected, message}, "collector rejected #{rejected} points: #{message}"}
        end

      {:ok, {{_, status, _}, _headers, response}} ->
        # The signature excludes the body: a collector that echoes a timestamp
        # or a request id in its error would otherwise make every failure look
        # new and defeat the collapsing.
        {:error, {:http, status},
         "HTTP #{status} from #{state.url}: #{inspect(binary_part(response, 0, min(byte_size(response), 300)))}"}

      {:error, reason} ->
        {:error, {:transport, transport_class(reason)},
         "#{state.url} unreachable: #{inspect(reason)}"}
    end
  end

  # `:httpc` reports a connect failure as a nested term carrying the resolved
  # address, which differs between attempts on a multi-homed host. Classify by
  # the innermost cause so a flapping address stays one fault.
  defp transport_class({:failed_connect, details}) when is_list(details) do
    case List.keyfind(details, :inet, 0) do
      {:inet, _families, reason} -> {:failed_connect, reason}
      _ -> :failed_connect
    end
  end

  defp transport_class(reason) when is_atom(reason), do: reason
  defp transport_class(reason), do: elem_or(reason)

  defp elem_or(reason) when is_tuple(reason) and tuple_size(reason) > 0, do: elem(reason, 0)
  defp elem_or(_reason), do: :unknown

  defp compress(body, :none, headers), do: {body, headers}

  defp compress(body, :gzip, headers),
    do: {:zlib.gzip(body), [{"content-encoding", "gzip"} | headers]}

  # `:zstd` ships with OTP 28; on anything older the module simply is not
  # there. The branch below already falls back to gzip at runtime, so the
  # only thing to suppress is the compile-time reference — without this,
  # `--warnings-as-errors` fails the build on every supported OTP under 28,
  # which is most of the support matrix.
  @compile {:no_warn_undefined, :zstd}
  defp compress(body, :zstd, headers) do
    if Code.ensure_loaded?(:zstd) do
      {:zstd.compress(body), [{"content-encoding", "zstd"} | headers]}
    else
      compress(body, :gzip, headers)
    end
  end

  # A dedicated `:httpc` profile keeps metric exports out of the default
  # connection pool, so a slow collector cannot starve the application's own
  # HTTP clients. The Erlang OTLP exporter does the same thing for the same
  # reason.
  defp ensure_httpc do
    case :inets.start(:httpc, profile: @profile) do
      {:ok, _pid} -> :ok
      {:error, {:already_started, _}} -> :ok
    end

    :httpc.set_options([{:max_keep_alive_length, 2}, {:keep_alive_timeout, 120_000}], @profile)
  end

  defp endpoint(opts) do
    base =
      Keyword.get(opts, :endpoint) ||
        System.get_env("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") ||
        env_join(System.get_env("OTEL_EXPORTER_OTLP_ENDPOINT")) ||
        "http://localhost:4318/v1/metrics"

    if String.ends_with?(base, "/v1/metrics"),
      do: base,
      else: String.trim_trailing(base, "/") <> "/v1/metrics"
  end

  defp env_join(nil), do: nil
  defp env_join(base), do: String.trim_trailing(base, "/") <> "/v1/metrics"

  defp headers(opts) do
    env =
      case System.get_env("OTEL_EXPORTER_OTLP_HEADERS") do
        nil ->
          []

        raw ->
          raw
          |> String.split(",", trim: true)
          |> Enum.flat_map(fn pair ->
            case String.split(pair, "=", parts: 2) do
              [k, v] -> [{String.trim(k), String.trim(v)}]
              _ -> []
            end
          end)
      end

    env ++ Keyword.get(opts, :headers, [])
  end
end
