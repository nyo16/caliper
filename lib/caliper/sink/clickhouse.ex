defmodule Caliper.Sink.ClickHouse do
  @moduledoc """
  Pushes metrics into ClickHouse over gRPC, using the OpenTelemetry
  Collector's metrics schema.

      sink Caliper.Sink.ClickHouse,
        database: "otel",
        export_interval: 10_000

  | Option | Default | Meaning |
  |---|---|---|
  | `:database` | `"otel"` | database holding the four metrics tables |
  | `:tables` | `%{}` | per-kind table name overrides |
  | `:pool` | huginn's default | `GrpcConnectionPool` pool name |
  | `:user` / `:password` | huginn's config | credentials, per insert |
  | `:settings` | `%{}` | ClickHouse settings applied to each insert |
  | `:async_insert` | `true` | see below |
  | `:compression` | `"gzip"` | `"none"`, `"gzip"`, `"deflate"`, `"stream_gzip"` |
  | `:max_payload_bytes` | 16 MiB | larger exports are split into several inserts |
  | `:export_interval` | `10_000` | milliseconds |
  | `:temporality` | `:cumulative` | or `:delta` |
  | `:histograms` | `:exponential` | or `:explicit` |

  Everything else is `Caliper.Sink.Push`'s: `:resource`, `:shutdown_timeout`,
  the delta checkpoint and the fault collapsing.

  ## The tables are yours

  This sink issues no DDL. A metrics exporter holding `CREATE` and `ALTER` on
  the database it writes to is a privilege most operators will not grant, and
  a wrong automatic migration against a table of months of history cannot be
  undone. Print the statements and apply them yourself:

      mix caliper.clickhouse.ddl --database otel

  `Caliper.ClickHouse.Schema` documents what they are and why they match the
  Collector's exporter exactly. If a table is missing or has drifted, the
  insert fails by name — the `RowBinaryWithNamesAndTypes` header makes the
  server check every column name and type before it parses a row — rather
  than writing plausible nonsense into the wrong column.

  ## Batching

  One export is one `INSERT` per non-empty table. That is already the shape
  ClickHouse asks for: batch client-side, keep inserts to roughly one a
  second, prefer fewer and larger. At the default ten-second interval a
  reporter sends 0.1 inserts a second per table, two orders of magnitude
  inside the guidance, so `async_insert` is a convenience rather than a
  necessity here. It defaults to on with `wait_for_async_insert` also on,
  which is the combination ClickHouse recommends: the server still confirms
  the write before this sink advances its delta checkpoint.

  Retries are safe. ClickHouse deduplicates identical insert batches, and an
  export that failed is resent byte-identical — the checkpoint does not move
  until the server accepts it, so the same rows are rebuilt from the same
  snapshot state.

  ## Why gRPC

  Through [huginn](https://hex.pm/packages/huginn), which is a pooled gRPC
  client. The protocol carries a `FORMAT` payload exactly as the HTTP
  interface does, so the server-side parse cost is identical and the choice
  is about connection handling rather than throughput. One caveat worth
  knowing: a gRPC call occupies a connection slot from the same
  `max_connections` budget as every other protocol, so this sink keeps one
  insert in flight at a time.
  """

  alias Caliper.ClickHouse.Schema
  alias Caliper.Sink.Push

  @behaviour Caliper.Sink

  @impl Caliper.Sink
  def name, do: :clickhouse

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
      sink: :clickhouse,
      suffix: ClickHouse,
      label: "ClickHouse",
      transport: __MODULE__.Transport,
      # Not configurable: this sink's rows *are* the ClickHouse schema.
      encoding: :clickhouse
    )
    |> Push.child_spec()
  end

  @doc "Exports immediately."
  def flush(reporter), do: Push.flush(reporter, ClickHouse)

  defmodule Transport do
    @moduledoc false
    # Inserts RowBinary rows through huginn's pooled gRPC client.

    @behaviour Caliper.Sink.Transport

    @compile {:no_warn_undefined, Huginn}

    alias Caliper.ClickHouse.Schema

    @impl true
    def init(opts) do
      if Code.ensure_loaded?(Huginn) do
        {:ok,
         %{
           database: Keyword.get(opts, :database, "otel"),
           tables: Keyword.get(opts, :tables, %{}),
           max_bytes: Keyword.get(opts, :max_payload_bytes, 16 * 1024 * 1024),
           query_opts: query_opts(opts)
         }}
      else
        {:error,
         "Caliper.Sink.ClickHouse needs the :huginn package. " <>
           "Add {:huginn, \"~> 0.6\"} to your deps."}
      end
    end

    # Built once at init rather than per insert: these are static
    # configuration, and an insert runs every export tick.
    defp query_opts(opts) do
      settings =
        opts
        |> Keyword.get(:settings, %{})
        |> Map.new(fn {k, v} -> {to_string(k), to_string(v)} end)
        |> put_async(Keyword.get(opts, :async_insert, true))

      [
        settings: settings,
        input_compression: Keyword.get(opts, :compression, "gzip")
      ]
      |> maybe_put(:user_name, Keyword.get(opts, :user))
      |> maybe_put(:password, Keyword.get(opts, :password))
      |> maybe_put(:pool, Keyword.get(opts, :pool))
    end

    # `wait_for_async_insert` travels with `async_insert`, always on. The
    # fire-and-forget mode acknowledges before the data is on disk, which
    # would let this sink advance its delta checkpoint over rows the server
    # later rejects — the one failure the checkpoint exists to prevent.
    defp put_async(settings, false), do: settings

    defp put_async(settings, true) do
      settings
      |> Map.put_new("async_insert", "1")
      |> Map.put_new("wait_for_async_insert", "1")
    end

    defp maybe_put(opts, _key, nil), do: opts
    defp maybe_put(opts, key, value), do: Keyword.put(opts, key, value)

    @impl true
    def target(%{database: database}), do: "clickhouse/#{database}"

    @impl true
    def max_payload_bytes(%{max_bytes: max}), do: max

    @impl true
    def send({kind, rows}, state) do
      sql = Schema.insert(kind, state.database, table(kind, state))

      case Huginn.insert(sql, rows, state.query_opts) do
        {:ok, _result} ->
          :ok

        {:error, reason} ->
          {:error, signature(reason), "#{table(kind, state)} insert failed: #{describe(reason)}"}
      end
    catch
      # `pubsub_grpc` taught this lesson: a pooled gRPC client converts most
      # connection failures into an error tuple but lets an exit from the
      # channel process through, and an exit here would take the sink down
      # with its delta checkpoint.
      :exit, reason ->
        {:error, {:exit, class(reason)}, "ClickHouse insert exited: #{inspect(reason)}"}
    end

    defp table(kind, %{tables: tables}), do: tables[kind] || Schema.default_table(kind)

    # Collapses a run of identical failures into one log line, so it must
    # exclude anything that varies per attempt. `Huginn.Error`'s `reason` and
    # `code` are both stable — `:connection`, `:server`, a ClickHouse error
    # number — while `message` carries row offsets and query ids that are
    # not. Matching on `code` alone would be worse than useless: it is `nil`
    # for every transport failure, so an unreachable server and a missing
    # table would collapse into each other.
    #
    # `Huginn.insert/3` fails with a `Huginn.Error` and nothing else, so
    # there is no fallback clause: Dialyzer proves one unreachable, and an
    # unreachable clause is a claim about the contract that is not true.
    defp signature(%{__struct__: Huginn.Error, reason: reason, code: code}), do: {reason, code}

    defp describe(%{__struct__: Huginn.Error, code: nil, message: message}),
      do: truncate(message)

    defp describe(%{__struct__: Huginn.Error, code: code, message: message}),
      do: "code #{code}: #{truncate(message)}"

    defp truncate(message), do: String.slice(to_string(message), 0, 300)

    defp class(reason) when is_tuple(reason) and tuple_size(reason) > 0, do: elem(reason, 0)
    defp class(reason), do: reason

    # A schema problem is permanent: the table is missing, or a column it
    # declares is not the column we encode. Reconnecting cannot fix either,
    # and the sink keeps retrying on its interval regardless, so the state is
    # only discarded for failures that a fresh connection might clear.
    #
    # The transport state here is pure configuration — huginn owns the pool —
    # so there is nothing to rebuild for a connection failure either. Only an
    # exit is treated as stale, on the chance that it took something with it.
    @impl true
    def stale?({:exit, _}, _state), do: true
    def stale?(_signature, _state), do: false
  end

  @doc "The table each metric kind is written to, after any `:tables` override."
  @spec tables(keyword()) :: %{Schema.kind() => binary()}
  def tables(opts \\ []) do
    overrides = Keyword.get(opts, :tables, %{})
    Map.new(Schema.kinds(), fn kind -> {kind, overrides[kind] || Schema.default_table(kind)} end)
  end
end
