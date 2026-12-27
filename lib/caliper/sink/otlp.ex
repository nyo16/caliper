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
    * `:compression` — `:gzip` (default), `:zstd`, or `:none`.
    * `:timeout` — request timeout, default 10_000.
  """

  @behaviour Caliper.Sink

  alias Caliper.Sink.Push

  @impl Caliper.Sink
  def name, do: :otlp

  @impl Caliper.Sink
  def capabilities,
    do: [:counter, :sum, :gauge, :histogram, :exponential_histogram, :delta, :cumulative]

  @impl Caliper.Sink
  def child_spec(reporter, opts), do: child_spec(Keyword.put(opts, :reporter, reporter))

  @doc """
  Child spec for supervising this sink directly, with `:reporter` in `opts`.

  Declaring it with `sink Caliper.Sink.OTLP, …` goes through `child_spec/2`
  instead and is the usual way in.
  """
  def child_spec(opts) do
    opts
    |> Keyword.merge(sink: :otlp, suffix: OTLP, label: "OTLP", transport: __MODULE__.Transport)
    |> Push.child_spec()
  end

  @doc "Exports immediately. Useful in tests and on shutdown."
  def flush(reporter), do: Push.flush(reporter, OTLP)

  @doc false
  defdelegate encode(snapshot, state), to: Caliper.OTLP.Encode

  defmodule Transport do
    @moduledoc false
    # OTLP/HTTP + protobuf over `:httpc`.

    @behaviour Caliper.Sink.Transport

    alias Caliper.OTLP.Proto

    @profile :caliper_otlp

    @impl true
    def init(opts) do
      ensure_httpc()

      url = endpoint(opts)

      {:ok,
       %{
         url: url,
         display: redact(url),
         headers: headers(opts),
         compression: Keyword.get(opts, :compression, :gzip),
         timeout: Keyword.get(opts, :timeout, 10_000)
       }}
    end

    @impl true
    def target(%{display: display}), do: display

    # Every fault line names its destination, and a destination is the one
    # piece of sink configuration that routinely carries a credential: both
    # `https://user:token@host/v1/metrics` and a signed URL with the key in
    # the query string are accepted by collectors and by `:httpc`. Logging
    # either verbatim copies it into whatever ships the application's logs,
    # which is usually a system with a wider audience than its config. The
    # scheme, host, port and path are what makes a fault line useful; the
    # credential adds nothing to it.
    defp redact(url) do
      uri = URI.parse(url)

      %{
        uri
        | userinfo: uri.userinfo && "***",
          query: uri.query && "***"
      }
      |> URI.to_string()
    end

    @impl true
    def send(body, state) do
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
           "HTTP #{status} from #{state.display}: #{inspect(binary_part(response, 0, min(byte_size(response), 300)))}"}

        {:error, reason} ->
          {:error, {:transport, transport_class(reason)},
           "#{state.display} unreachable: #{inspect(reason)}"}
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

    # `:zstd` is stdlib from OTP 28, which is this library's floor, so there is
    # no version in which it has to be probed for or fallen back from.
    defp compress(body, :zstd, headers),
      do: {:zstd.compress(body), [{"content-encoding", "zstd"} | headers]}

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
end
