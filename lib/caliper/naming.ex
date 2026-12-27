defmodule Caliper.Naming do
  @moduledoc """
  Name, unit and escaping rules, applied once per metric at registration.

  Implements the OpenTelemetry <-> Prometheus compatibility rules
  (https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/):

    * UCUM unit -> Prometheus unit word, appended as a name suffix unless the
      name already ends with it;
    * `_total` appended to monotonic counters;
    * characters outside `[a-zA-Z0-9_:]` replaced with `_`, runs collapsed;
    * the unit suffix comes *before* the type suffix.

  `telemetry_metrics_prometheus_core` runs two regexes per metric per scrape and
  `peep` re-sanitizes the name on every scrape. Doing it once is strictly better
  and is the reason these functions are not on any hot path.
  """

  # {scale applied at export, prometheus unit word, UCUM unit}
  #
  # `:unit` and `:count` mean "no unit declared", and their UCUM is the empty
  # string, not `"1"`. UCUM `1` is the *dimensionless ratio*, so a consumer
  # that follows the compatibility rules appends a `_ratio` suffix to it —
  # correct for `:ratio` below, and wrong for a count of processes. Sending
  # `"1"` for both made a metric's name depend on how it travelled:
  # `beam_resources_live` when scraped from the Prometheus sink, and
  # `beam_resources_live_ratio` once the same series went through a collector.
  # An absent unit has no suffix to add, so both paths now agree.
  @units %{
    :unit => {1, nil, ""},
    :count => {1, nil, ""},
    :byte => {1, "bytes", "By"},
    :kilobyte => {1, "kilobytes", "kBy"},
    :megabyte => {1, "megabytes", "MBy"},
    :second => {1, "seconds", "s"},
    :millisecond => {1, "milliseconds", "ms"},
    :microsecond => {1, "microseconds", "us"},
    :nanosecond => {1, "nanoseconds", "ns"},
    :percent => {1, "percent", "%"},
    # The one genuine dimensionless ratio: UCUM `1` is exactly right, and the
    # `_ratio` a collector appends matches the suffix the Prometheus sink
    # writes itself.
    :ratio => {1, "ratio", "1"},
    :hertz => {1, "hertz", "Hz"},
    :celsius => {1, "celsius", "Cel"},
    :joule => {1, "joules", "J"},
    :watt => {1, "watts", "W"},
    :volt => {1, "volts", "V"},
    :ampere => {1, "amperes", "A"}
  }

  @time_units %{
    :native => :native,
    :second => 1,
    :millisecond => 1_000,
    :microsecond => 1_000_000,
    :nanosecond => 1_000_000_000
  }

  @doc """
  Resolves a unit declaration into `{export_scale, prometheus_word, ucum}`.

  `{:native, :millisecond}` means "measurements arrive in `:erlang.monotonic_time`
  native units; divide by the native-per-millisecond ratio at export". The ratio
  is resolved here, at registration, so no conversion closure and no boxed float
  ever appear on the observe path.
  """
  @spec unit_info(term()) :: {number(), String.t() | nil, String.t()}
  def unit_info({:native, to}) when is_map_key(@time_units, to) do
    per_second = :erlang.convert_time_unit(1, :second, :native)
    {_, word, ucum} = Map.fetch!(@units, to)
    {Map.fetch!(@time_units, to) / per_second, word, ucum}
  end

  def unit_info({from, to}) when is_map_key(@time_units, from) and is_map_key(@time_units, to) do
    {_, word, ucum} = Map.fetch!(@units, to)
    {Map.fetch!(@time_units, to) / Map.fetch!(@time_units, from), word, ucum}
  end

  def unit_info({:byte, :kilobyte}), do: {1 / 1024, "kilobytes", "kBy"}
  def unit_info({:byte, :megabyte}), do: {1 / 1_048_576, "megabytes", "MBy"}

  def unit_info(unit) when is_map_key(@units, unit), do: Map.fetch!(@units, unit)

  def unit_info({scale, unit}) when is_number(scale) do
    {_, word, ucum} = unit_info(unit)
    {scale, word, ucum}
  end

  def unit_info(other) do
    raise ArgumentError,
          "unknown unit #{inspect(other)}; expected one of #{inspect(Map.keys(@units))}, " <>
            "a {from, to} time-unit pair, or {scale, unit}"
  end

  @doc """
  Builds the exported Prometheus metric name: `prefix_name[_unit][_total]`.
  """
  @spec prometheus_name([atom()], String.t() | nil, String.t(), boolean()) :: String.t()
  def prometheus_name(segments, unit_word, prom_kind, monotonic?) do
    base = segments |> Enum.map_join("_", &to_string/1) |> sanitize()

    base
    |> append_suffix(unit_word)
    |> append_total(prom_kind, monotonic?)
  end

  @doc "Builds the OTLP metric name — dotted, unsanitized, no suffixes."
  @spec otlp_name([atom()]) :: String.t()
  def otlp_name(segments), do: Enum.map_join(segments, ".", &to_string/1)

  defp append_suffix(name, nil), do: name

  defp append_suffix(name, unit_word) do
    if String.ends_with?(name, "_" <> unit_word) or name == unit_word,
      do: name,
      else: name <> "_" <> unit_word
  end

  defp append_total(name, "counter", true) do
    if String.ends_with?(name, "_total"), do: name, else: name <> "_total"
  end

  defp append_total(name, _kind, _monotonic), do: name

  @doc """
  Sanitizes a metric or label name to `[a-zA-Z_:][a-zA-Z0-9_:]*`, collapsing
  runs of `_` and stripping leading digits.
  """
  @spec sanitize(String.t()) :: String.t()
  def sanitize(name) when is_binary(name) do
    name
    |> do_sanitize(<<>>, false)
    |> strip_leading()
  end

  defp do_sanitize(<<c, rest::binary>>, acc, _prev_us)
       when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c == ?: do
    do_sanitize(rest, <<acc::binary, c>>, false)
  end

  defp do_sanitize(<<_, rest::binary>>, acc, true), do: do_sanitize(rest, acc, true)

  defp do_sanitize(<<_, rest::binary>>, acc, false),
    do: do_sanitize(rest, <<acc::binary, ?_>>, true)

  defp do_sanitize(<<>>, acc, _), do: acc

  defp strip_leading(<<c, rest::binary>>) when c in ?0..?9, do: strip_leading(rest)
  defp strip_leading(other), do: other

  @doc "Sanitizes a label key. Same rules as names minus `:`."
  @spec label_key(atom() | String.t()) :: String.t()
  def label_key(key) when is_atom(key), do: key |> Atom.to_string() |> label_key()
  def label_key(key) when is_binary(key), do: key |> String.replace(":", "_") |> sanitize()

  @doc "Escapes a `# HELP` payload: backslash and newline only, per the exposition format."
  @spec escape_help(term()) :: binary()
  def escape_help(value), do: value |> to_str() |> esc_help(<<>>)

  defp esc_help(<<?\\, rest::binary>>, acc), do: esc_help(rest, <<acc::binary, ?\\, ?\\>>)
  defp esc_help(<<?\n, rest::binary>>, acc), do: esc_help(rest, <<acc::binary, ?\\, ?n>>)
  defp esc_help(<<c, rest::binary>>, acc), do: esc_help(rest, <<acc::binary, c>>)
  defp esc_help(<<>>, acc), do: acc

  @doc "Escapes a label *value*: backslash, double quote and newline."
  @spec escape_label(term()) :: binary()
  def escape_label(value), do: value |> to_str() |> esc_label(<<>>)

  defp esc_label(<<?\\, rest::binary>>, acc), do: esc_label(rest, <<acc::binary, ?\\, ?\\>>)
  defp esc_label(<<?", rest::binary>>, acc), do: esc_label(rest, <<acc::binary, ?\\, ?">>)
  defp esc_label(<<?\n, rest::binary>>, acc), do: esc_label(rest, <<acc::binary, ?\\, ?n>>)
  defp esc_label(<<c, rest::binary>>, acc), do: esc_label(rest, <<acc::binary, c>>)
  defp esc_label(<<>>, acc), do: acc

  @doc """
  Coerces a tag value to a binary.

  Atoms and binaries are the fast paths. Module atoms lose the `Elixir.` prefix,
  which is what every dashboard wants and what prom_ex spends a `String.trim_leading/2`
  per event per metric to achieve.
  """
  @spec to_str(term()) :: binary()
  def to_str(value) when is_binary(value), do: value
  def to_str(nil), do: ""
  def to_str(true), do: "true"
  def to_str(false), do: "false"

  def to_str(value) when is_atom(value) do
    case Atom.to_string(value) do
      "Elixir." <> rest -> rest
      other -> other
    end
  end

  def to_str(value) when is_integer(value), do: Integer.to_string(value)
  def to_str(value) when is_float(value), do: Float.to_string(value)
  def to_str(value) when is_list(value), do: Enum.map_join(value, ",", &to_str/1)
  def to_str(value), do: inspect(value)

  @doc """
  Formats a number for the exposition format.

  Prometheus wants `+Inf` spelled out and canonical float formatting so that
  `le` label values stay byte-identical between scrapes (otherwise each scrape
  mints a new series).
  """
  @spec number(number() | :infinity) :: iodata()
  def number(:infinity), do: "+Inf"
  def number(n) when is_integer(n), do: Integer.to_string(n)

  def number(n) when is_float(n) do
    if n == :math.floor(n) and abs(n) < 1.0e15 do
      [Integer.to_string(trunc(n)), ".0"]
    else
      Float.to_string(n)
    end
  end
end
