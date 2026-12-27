defmodule Mix.Tasks.Caliper.Clickhouse.Ddl do
  @shortdoc "Prints the CREATE TABLE statements Caliper.Sink.ClickHouse writes to"

  @moduledoc """
  Prints the ClickHouse DDL for Caliper's metrics tables.

      mix caliper.clickhouse.ddl
      mix caliper.clickhouse.ddl --database observability --ttl-days 30
      mix caliper.clickhouse.ddl --out priv/clickhouse/schema.sql

  The statements match the OpenTelemetry Collector's `clickhouseexporter`
  column for column, so a table created from this output and one created by a
  Collector are the same table — see `Caliper.ClickHouse.Schema`.

  ## Why this prints instead of executing

  `Caliper.Sink.ClickHouse` issues no DDL at any point. A metrics exporter
  holding `CREATE` and `ALTER` on the database it writes to is a privilege
  most operators will not grant, and an automatic migration that gets it
  wrong against a table holding months of history cannot be undone. Review
  these, then apply them the way you apply every other schema change.

  ## Options

    * `--database` — database the tables live in (default: `otel`)
    * `--engine` — table engine (default: `MergeTree`)
    * `--ttl-days` — drop rows older than N days; omitted means no TTL
    * `--out` — write to a file instead of standard output

  There is no `--cluster`: `ON CLUSTER` goes with a replicated engine, and
  `ReplicatedMergeTree` needs Keeper paths that only the operator knows. Pass
  the whole engine clause instead — and note that one `--engine` string is
  used for all four tables, so the path must vary per table or they will
  collide on one Keeper node:

      --engine "ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')"
  """

  use Mix.Task

  alias Caliper.ClickHouse.Schema

  @switches [database: :string, engine: :string, ttl_days: :integer, out: :string]

  @impl Mix.Task
  def run(argv) do
    {opts, _argv} = OptionParser.parse!(argv, strict: @switches)

    # Semicolon-terminated: this output is meant to be piped into
    # `clickhouse-client --multiquery` or pasted whole, and without
    # terminators the parser reads the second CREATE as a continuation of
    # the first and fails on it.
    sql = Enum.map_join(Schema.kinds(), "\n\n", &(Schema.ddl(&1, ddl_opts(opts)) <> ";\n"))

    case Keyword.get(opts, :out) do
      nil ->
        Mix.shell().info(sql)

      path ->
        File.mkdir_p!(Path.dirname(path))
        File.write!(path, sql)
        Mix.shell().info("Wrote #{path} (#{length(Schema.kinds())} tables)")
    end
  end

  defp ddl_opts(opts) do
    [
      database: Keyword.get(opts, :database, "otel"),
      engine: engine(opts),
      ttl_days: Keyword.get(opts, :ttl_days, 0)
    ]
  end

  defp engine(opts), do: Keyword.get(opts, :engine, "MergeTree")
end
