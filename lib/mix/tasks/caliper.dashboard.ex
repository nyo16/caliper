defmodule Mix.Tasks.Caliper.Dashboard do
  @shortdoc "Generates a Grafana dashboard from a Caliper reporter"

  @moduledoc """
  Generates a Grafana dashboard JSON file from a reporter's metric declarations.

      mix caliper.dashboard MyApp.Metrics --out priv/dashboards/app.json
      mix caliper.dashboard MyApp.Metrics --only phoenix,ecto --stdout

  ## Options

    * `--out PATH` — file to write. Defaults to `priv/dashboards/<uid>.json`.
    * `--stdout` — write to standard output instead of a file.
    * `--title TITLE` — dashboard title.
    * `--uid UID` — dashboard uid.
    * `--datasource UID` — pin a datasource uid instead of the portable
      `${DS_PROMETHEUS}` dashboard variable.
    * `--only a,b` / `--except a,b` — restrict the metric groups included.
    * `--visible-variables N` — how many tag filters to show in the filter bar,
      default 12. Every label still gets a variable so the queries resolve;
      the rest are emitted hidden, because a reporter with two dozen
      integrations otherwise fills half the viewport with filters.
    * `--compact` — emit minified JSON.
    * `--check` — write nothing; exit non-zero if the file on disk differs
      from what the declarations produce. A committed dashboard that no
      longer matches its metrics is worse than no dashboard, because the
      panels still render — empty.

  The application is started first, so integrations that read `:requires`
  modules or application configuration resolve exactly as they do at runtime.
  """

  use Mix.Task

  @switches [
    out: :string,
    stdout: :boolean,
    title: :string,
    uid: :string,
    datasource: :string,
    only: :string,
    except: :string,
    compact: :boolean,
    check: :boolean,
    visible_variables: :integer
  ]

  @impl Mix.Task
  def run(args) do
    {opts, argv} = OptionParser.parse!(args, strict: @switches)

    module =
      case argv do
        [module] -> module
        _ -> Mix.raise("expected exactly one reporter module, got: #{inspect(argv)}")
      end

    # The project has to be compiled and started before the reporter module can
    # be resolved at all: in an umbrella or a fresh checkout nothing has loaded
    # it yet, and integrations may read application configuration.
    Mix.Task.run("app.start")

    reporter = resolve!(module)

    unless function_exported?(reporter, :__caliper_metrics__, 1) do
      Mix.raise("#{inspect(reporter)} is not a Caliper reporter (use Caliper, otp_app: ...)")
    end

    dashboard = Caliper.Grafana.dashboard(reporter, dashboard_opts(opts))
    json = Caliper.Grafana.to_json(dashboard, pretty: not Keyword.get(opts, :compact, false))

    cond do
      Keyword.get(opts, :check, false) ->
        check!(Keyword.get(opts, :out) || default_path(dashboard), json)

      Keyword.get(opts, :stdout, false) ->
        Mix.shell().info(json)

      true ->
        path = Keyword.get(opts, :out) || default_path(dashboard)
        File.mkdir_p!(Path.dirname(path))
        File.write!(path, json)

        Mix.shell().info(
          "Wrote #{path} (#{length(dashboard["panels"])} panels, " <>
            "#{length(dashboard["templating"]["list"])} variables)"
        )
    end
  end

  defp check!(path, json) do
    case File.read(path) do
      {:ok, ^json} ->
        Mix.shell().info("#{path} is up to date.")

      {:ok, _stale} ->
        Mix.raise("#{path} is out of date. Run: mix caliper.dashboard --out #{path}")

      {:error, :enoent} ->
        Mix.raise("#{path} does not exist. Run: mix caliper.dashboard --out #{path}")

      {:error, reason} ->
        Mix.raise("could not read #{path}: #{:file.format_error(reason)}")
    end
  end

  defp dashboard_opts(opts) do
    [
      title: Keyword.get(opts, :title),
      uid: Keyword.get(opts, :uid),
      datasource: Keyword.get(opts, :datasource),
      only: groups(Keyword.get(opts, :only)),
      except: groups(Keyword.get(opts, :except)),
      visible_variables: Keyword.get(opts, :visible_variables)
    ]
    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
  end

  defp groups(nil), do: nil

  defp groups(list) do
    list |> String.split(",", trim: true) |> Enum.map(&String.trim/1)
  end

  defp default_path(dashboard), do: Path.join(["priv", "dashboards", dashboard["uid"] <> ".json"])

  defp resolve!(module) do
    # A Mix task argument, typed by a developer at a shell, resolved once per
    # invocation in a VM that exits straight after. `safe_concat/1` would
    # reject a reporter whose module has not been loaded yet, which is the
    # normal case before `Code.ensure_compiled/1` below runs.
    # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
    reporter = Module.concat([module])

    case Code.ensure_compiled(reporter) do
      {:module, module} -> module
      {:error, reason} -> Mix.raise("could not load #{module}: #{inspect(reason)}")
    end
  end
end
