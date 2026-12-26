defmodule Caliper.Avro.Schema do
  @moduledoc """
  One Avro schema for every metric Caliper can produce.

  OTLP is nested — resource holds scopes, scopes hold metrics, metrics hold
  points — and it uses a different message per metric kind. That shape suits a
  collector and suits nothing else: a warehouse, a stream processor or a lake
  wants rows.

  So this flattens to **one record per data point**, and an Avro union over
  the value field collapses all four kinds into a single schema:

      value: ["null", "long", "double", Histogram, ExponentialHistogram]

  A counter is a `long`, a gauge may be either, and both histogram shapes are
  records. One schema, one topic, one table — and a reader that has never
  heard of OTLP can still answer "p99 by route" from it.

  ## What this costs

  Resource attributes are repeated on every row rather than shared by a
  thousand points the way OTLP shares them. That is a real size increase on
  the wire, which columnar storage and Kafka's batch compression both erase,
  since the repeated values dictionary-encode to nothing. It is a bad trade
  for a push-to-collector path and a good one for storage.

  The harder cost: **the OpenTelemetry Collector cannot read this.** Its Kafka
  receiver handles `otlp_proto` and `otlp_json` for metrics, not Avro. Pick
  Avro when the consumer is your own pipeline, and OTLP when it is a
  collector.

  ## Field notes

  `attributes` and `resource` are `map<string>` rather than an array of
  key/value records, because every Caliper label is already a string and a
  map is what every query engine maps onto a struct column.

  `kind` and `temporality` are enums, so a reader cannot be handed a value it
  has no case for.

  Histogram `bounds`/`counts` follow the OTLP convention exactly: `counts` has
  one more element than `bounds`, the last being the `+Inf` bucket. The
  exponential record carries `scale` and `offset` so the bucket boundaries are
  reconstructible as `base^(offset+i)` with `base = 2^(2^-scale)`, which is
  the whole reason the representation is lossless.
  """

  @schema %{
    "type" => "record",
    "name" => "MetricPoint",
    "namespace" => "caliper",
    "doc" => "A single metric data point, flattened from OTLP.",
    "fields" => [
      %{"name" => "name", "type" => "string"},
      %{"name" => "description", "type" => "string", "default" => ""},
      %{"name" => "unit", "type" => "string", "default" => ""},
      %{
        "name" => "kind",
        "type" => %{
          "type" => "enum",
          "name" => "Kind",
          "symbols" => ["SUM", "GAUGE", "HISTOGRAM", "EXPONENTIAL_HISTOGRAM"]
        }
      },
      %{
        "name" => "temporality",
        "type" => %{
          "type" => "enum",
          "name" => "Temporality",
          "symbols" => ["CUMULATIVE", "DELTA"]
        }
      },
      %{"name" => "monotonic", "type" => "boolean", "default" => false},
      %{"name" => "start_time_unix_nano", "type" => "long"},
      %{"name" => "time_unix_nano", "type" => "long"},
      %{"name" => "resource", "type" => %{"type" => "map", "values" => "string"}},
      %{"name" => "attributes", "type" => %{"type" => "map", "values" => "string"}},
      %{
        "name" => "value",
        "type" => [
          "null",
          "long",
          "double",
          %{
            "type" => "record",
            "name" => "Histogram",
            "fields" => [
              %{"name" => "count", "type" => "long"},
              %{"name" => "sum", "type" => "double"},
              %{"name" => "min", "type" => ["null", "double"], "default" => nil},
              %{"name" => "max", "type" => ["null", "double"], "default" => nil},
              %{
                "name" => "bounds",
                "type" => %{"type" => "array", "items" => "double"},
                "doc" => "Upper bounds. One shorter than counts; the last count is +Inf."
              },
              %{"name" => "counts", "type" => %{"type" => "array", "items" => "long"}}
            ]
          },
          %{
            "type" => "record",
            "name" => "ExponentialHistogram",
            "fields" => [
              %{"name" => "count", "type" => "long"},
              %{"name" => "sum", "type" => "double"},
              %{"name" => "min", "type" => ["null", "double"], "default" => nil},
              %{"name" => "max", "type" => ["null", "double"], "default" => nil},
              %{
                "name" => "scale",
                "type" => "int",
                "doc" => "Bucket base is 2^(2^-scale)."
              },
              %{"name" => "zero_count", "type" => "long"},
              %{
                "name" => "offset",
                "type" => "int",
                "doc" => "Index of the first bucket; bucket i covers base^(offset+i)."
              },
              %{"name" => "counts", "type" => %{"type" => "array", "items" => "long"}}
            ]
          }
        ]
      }
    ]
  }

  # The union branch order above is the wire contract: a union is encoded as
  # the branch index, so reordering these silently reinterprets every value
  # ever written.
  @null 0
  @long 1
  @double 2
  @histogram 3
  @exp_histogram 4

  @doc "The schema as a map, ready to encode as JSON."
  @spec schema() :: map()
  def schema, do: @schema

  @doc """
  The schema as canonical JSON.

  This is what goes in an Avro object-container header, what a Schema Registry
  stores, and what a consumer needs to read anything this sink writes.
  """
  @spec json() :: String.t()
  def json, do: JSON.encode!(@schema)

  @doc false
  def union_index(:null), do: @null
  def union_index(:long), do: @long
  def union_index(:double), do: @double
  def union_index(:histogram), do: @histogram
  def union_index(:exp_histogram), do: @exp_histogram
end
