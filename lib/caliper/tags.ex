defmodule Caliper.Tags do
  @moduledoc """
  Compiles declarative tag specs into a closure that builds a tag *tuple*.

  Three things make this faster than every `Telemetry.Metrics` reporter:

    1. **A tuple, not a map.** The tag set is positional and closed, so there is
       nothing a map buys. Building `{200, "GET"}` costs 3 words; the map that
       `tag_values` functions return costs more to build, more to hash and more
       to copy into an ETS key.

    2. **No user closure in the common case.** `tag :status, from: [:conn, :status]`
       compiles to a direct map match. prom_ex runs an anonymous `tag_values`
       function per metric per event, and the Phoenix plugin's version calls
       `Phoenix.Router.route_info/4` — a full route match — three times per
       request, once for each of its three HTTP metrics.

    3. **No stringification.** Values stay as the raw terms the event carried.
       Atoms, integers and binaries are compared against declared domains with
       `==` and rendered to text exactly once, when the series is created.
       prom_ex does `Atom.to_string/1` plus `String.trim_leading/2` per module
       name per metric per event, allocating a fresh binary every time.
  """

  @type spec ::
          {:key, atom(), term()}
          | {:path, [atom(), ...], term()}
          | {:fun, (map() -> term())}
          | {:const, term()}

  @doc "Builds the extractor closure for an ordered list of tag specs."
  @spec compile([spec()]) :: (map() -> tuple())
  def compile([]), do: fn _ -> {} end
  def compile([a]), do: fn md -> {get(a, md)} end
  def compile([a, b]), do: fn md -> {get(a, md), get(b, md)} end
  def compile([a, b, c]), do: fn md -> {get(a, md), get(b, md), get(c, md)} end
  def compile([a, b, c, d]), do: fn md -> {get(a, md), get(b, md), get(c, md), get(d, md)} end

  def compile([a, b, c, d, e]),
    do: fn md -> {get(a, md), get(b, md), get(c, md), get(d, md), get(e, md)} end

  def compile([a, b, c, d, e, f]),
    do: fn md -> {get(a, md), get(b, md), get(c, md), get(d, md), get(e, md), get(f, md)} end

  def compile(specs) when is_list(specs) do
    fn md -> specs |> Enum.map(&get(&1, md)) |> List.to_tuple() end
  end

  @compile {:inline, get: 2}

  defp get({:key, key, default}, md) do
    case md do
      %{^key => nil} -> default
      %{^key => value} -> value
      _ -> default
    end
  end

  defp get({:path, path, default}, md), do: walk(path, md, default)
  defp get({:fun, fun}, md), do: fun.(md)
  defp get({:const, value}, _md), do: value

  defp walk([key], md, default) do
    case md do
      %{^key => nil} -> default
      %{^key => value} -> value
      _ -> default
    end
  end

  defp walk([key | rest], md, default) do
    case md do
      %{^key => inner} when is_map(inner) -> walk(rest, inner, default)
      _ -> default
    end
  end

  @doc """
  Normalizes a user-facing tag declaration into `{keys, specs, domains}`.

  Accepted shapes:

      tags: [:status, :method]                       # key lookup, nil -> ""
      tags: [status: [from: [:conn, :status]]]       # nested path
      tags: [method: ~w(GET POST)]                   # enumerated domain, dense storage
      tags: [kind: [values: [:a, :b], from: :type]]  # both
      tags: [host: [fun: &__MODULE__.host/1]]        # escape hatch
  """
  @spec normalize(list()) :: {[atom()], [spec()], %{atom() => [term()] | :dynamic}}
  def normalize(tags) do
    tags
    |> Enum.map(&normalize_one/1)
    |> Enum.reduce({[], [], %{}}, fn {key, spec, domain}, {keys, specs, domains} ->
      {[key | keys], [spec | specs], Map.put(domains, key, domain)}
    end)
    |> then(fn {keys, specs, domains} ->
      {Enum.reverse(keys), Enum.reverse(specs), domains}
    end)
  end

  defp normalize_one(key) when is_atom(key), do: {key, {:key, key, ""}, :dynamic}

  defp normalize_one({key, values}) when is_list(values) and is_atom(key) do
    if Keyword.keyword?(values) and values != [] do
      opts = values
      default = Keyword.get(opts, :default, "")

      spec =
        cond do
          fun = Keyword.get(opts, :fun) -> {:fun, fun}
          path = Keyword.get(opts, :from) -> from_spec(path, default)
          true -> {:key, key, default}
        end

      {key, spec, Keyword.get(opts, :values, :dynamic)}
    else
      # A bare list is the value domain.
      {key, {:key, key, ""}, values}
    end
  end

  defp from_spec(path, default) when is_list(path), do: {:path, path, default}
  defp from_spec(key, default) when is_atom(key), do: {:key, key, default}
end
