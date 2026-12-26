defmodule Caliper.GrafanaTest do
  use ExUnit.Case, async: true

  alias Caliper.Grafana
  alias Caliper.Grafana.PromQL
  alias Caliper.Metric
  alias Caliper.Test.Fixtures.Reporter

  setup_all do
    metrics = Caliper.Reporter.build_metrics(Reporter, [])
    %{dashboard: Grafana.dashboard(Reporter), metrics: metrics}
  end

  defp panels(dashboard), do: Enum.reject(dashboard["panels"], &(&1["type"] == "row"))

  defp exprs(dashboard) do
    dashboard |> panels() |> Enum.flat_map(fn p -> Enum.map(p["targets"], & &1["expr"]) end)
  end

  defp variable(dashboard, name) do
    Enum.find(dashboard["templating"]["list"], &(&1["name"] == name))
  end

  describe "dashboard structure" do
    test "round-trips through JSON", %{dashboard: dashboard} do
      assert dashboard |> JSON.encode!() |> JSON.decode!() == dashboard
    end

    test "sets the top-level dashboard fields", %{dashboard: dashboard} do
      assert dashboard["uid"] == Grafana.uid(Reporter)
      assert dashboard["title"] =~ "Reporter"
      assert dashboard["refresh"] == "10s"
      assert dashboard["schemaVersion"] == 39
      assert dashboard["time"] == %{"from" => "now-1h", "to" => "now"}
      assert "caliper" in dashboard["tags"]
      assert "demo" in dashboard["tags"]
    end

    test "opens one row per group, in declaration order", %{dashboard: dashboard} do
      rows = for p <- dashboard["panels"], p["type"] == "row", do: p["title"]
      assert rows == ["App", "Demo"]

      assert hd(dashboard["panels"])["type"] == "row"
    end

    test "honours :title, :uid and :datasource" do
      dashboard =
        Grafana.dashboard(Reporter, title: "Custom", uid: "custom-uid", datasource: "ds-1")

      assert dashboard["title"] == "Custom"
      assert dashboard["uid"] == "custom-uid"

      for panel <- panels(dashboard) do
        assert panel["datasource"] == %{"type" => "prometheus", "uid" => "ds-1"}
      end

      # A pinned datasource makes the DS_PROMETHEUS variable pointless.
      refute variable(dashboard, "DS_PROMETHEUS")
    end

    test "defaults to a portable templated datasource", %{dashboard: dashboard} do
      assert %{"type" => "datasource", "query" => "prometheus"} =
               variable(dashboard, "DS_PROMETHEUS")

      for panel <- panels(dashboard) do
        assert panel["datasource"] == %{"type" => "prometheus", "uid" => "${DS_PROMETHEUS}"}
      end
    end

    test ":only and :except filter groups" do
      only = Grafana.dashboard(Reporter, only: [:demo])
      assert for(p <- only["panels"], p["type"] == "row", do: p["title"]) == ["Demo"]

      except = Grafana.dashboard(Reporter, except: ["demo"])
      assert for(p <- except["panels"], p["type"] == "row", do: p["title"]) == ["App"]
    end
  end

  describe "panels" do
    test "every declared metric produces at least one panel", %{
      dashboard: dashboard,
      metrics: metrics
    } do
      all = exprs(dashboard)

      for %Metric{prom_name: name} <- metrics do
        assert Enum.any?(all, &String.contains?(&1, name)),
               "no panel queries #{name}"
      end
    end

    test "panel ids are unique", %{dashboard: dashboard} do
      ids = Enum.map(dashboard["panels"], & &1["id"])

      assert ids == Enum.uniq(ids)
      assert Enum.all?(ids, &is_integer/1)
    end

    test "gridPos never overlaps", %{dashboard: dashboard} do
      boxes = Enum.map(dashboard["panels"], & &1["gridPos"])

      for {a, i} <- Enum.with_index(boxes), {b, j} <- Enum.with_index(boxes), i < j do
        refute overlap?(a, b), "panels #{i} and #{j} overlap: #{inspect(a)} #{inspect(b)}"
        assert a["x"] + a["w"] <= 24
      end
    end

    test "counters become rate timeseries", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Cache lookups rate"))

      assert panel["type"] == "timeseries"
      assert [%{"expr" => expr, "legendFormat" => "{{result}}"}] = panel["targets"]

      assert expr ==
               "sum by (result) (rate(caliper_demo_cache_lookups_total" <>
                 "{job=~\"$job\", instance=~\"$instance\", result=~\"$result\"}[$__rate_interval]))"
    end

    test "a tagless gauge becomes a stat panel", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Uptime"))

      assert panel["type"] == "stat"
      assert get_in(panel, ["fieldConfig", "defaults", "unit"]) == "s"
      assert [%{"expr" => "caliper_demo_uptime_seconds" <> _}] = panel["targets"]
    end

    test "a tagged gauge becomes a timeseries without aggregation", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Queue depth"))

      assert panel["type"] == "timeseries"
      assert [%{"expr" => expr}] = panel["targets"]
      refute expr =~ "sum"
      assert expr =~ "queue=~\"$queue\""
    end

    test "histograms produce quantile, heatmap and throughput panels", %{dashboard: dashboard} do
      titles = dashboard |> panels() |> Enum.map(& &1["title"])

      assert "Duration quantiles" in titles
      assert "Duration distribution" in titles
      assert "Duration throughput" in titles
    end

    test "quantile panels query the real bucket series", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Duration quantiles"))
      bucket = "caliper_demo_duration_milliseconds_bucket"

      assert [p50, p90, p99] = panel["targets"]

      for target <- [p50, p90, p99] do
        assert target["expr"] =~ "histogram_quantile("
        assert target["expr"] =~ bucket
        assert target["expr"] =~ "sum by (le, method, status)"
      end

      assert p50["expr"] =~ "histogram_quantile(0.5,"
      assert p90["expr"] =~ "histogram_quantile(0.9,"
      assert p99["expr"] =~ "histogram_quantile(0.99,"
      assert p99["legendFormat"] == "p99 {{method}} / {{status}}"
    end

    test "the heatmap uses the bucket series in heatmap format", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Duration distribution"))

      assert panel["type"] == "heatmap"

      assert [%{"expr" => expr, "format" => "heatmap", "legendFormat" => "{{le}}"}] =
               panel["targets"]

      assert expr =~ "sum by (le) (rate(caliper_demo_duration_milliseconds_bucket"
      assert get_in(panel, ["options", "yAxis", "unit"]) == "ms"
    end

    test "throughput panels rate the _count series", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Duration throughput"))

      assert [%{"expr" => expr}] = panel["targets"]
      assert expr =~ "rate(caliper_demo_duration_milliseconds_count"
      assert get_in(panel, ["fieldConfig", "defaults", "unit"]) == "ops"
    end

    test "panels carry the declared documentation", %{dashboard: dashboard} do
      panel = Enum.find(panels(dashboard), &(&1["title"] == "Requests rate"))

      assert panel["description"] =~ "Requests served"
      assert panel["description"] =~ "caliper_demo_requests_total"
    end
  end

  describe "template variables" do
    test "enumerated domains become custom variables with exactly the declared values", %{
      dashboard: dashboard
    } do
      for {name, values} <- [
            {"method", ~w(GET POST)},
            {"result", ~w(hit miss)},
            {"plan", ~w(free pro)}
          ] do
        variable = variable(dashboard, name)

        assert variable["type"] == "custom"
        assert Enum.map(variable["options"], & &1["text"]) == values
        assert variable["query"] == Enum.join(values, ",")
        assert variable["multi"]
        assert variable["includeAll"]
      end
    end

    test "dynamic tags become label_values query variables", %{dashboard: dashboard} do
      status = variable(dashboard, "status")

      assert status["type"] == "query"
      assert status["definition"] == "label_values(caliper_demo_requests_total, status)"

      queue = variable(dashboard, "queue")
      assert queue["definition"] == "label_values(caliper_demo_queue_depth, queue)"
    end

    test "job and instance exist and are wired into every query", %{dashboard: dashboard} do
      assert variable(dashboard, "job")["definition"] == "label_values(up, job)"
      assert variable(dashboard, "instance")["definition"] =~ "job=~\"$job\""

      for expr <- exprs(dashboard) do
        assert expr =~ "job=~\"$job\""
        assert expr =~ "instance=~\"$instance\""
      end
    end

    test "every tag variable is referenced by at least one query", %{dashboard: dashboard} do
      all = Enum.join(exprs(dashboard), "\n")

      for variable <- dashboard["templating"]["list"],
          variable["type"] in ["custom", "query"],
          variable["name"] not in ["job", "instance"] do
        assert all =~ "#{variable["name"]}=~\"$#{variable["name"]}\""
      end
    end

    # A reporter with two dozen integrations produces several dozen labels,
    # and a filter bar that fills half the viewport is a dashboard nobody
    # scrolls past. Rarely-used labels still get a variable — the queries
    # reference them — but are emitted hidden.
    test "the filter bar is capped while every variable still exists" do
      dashboard = Caliper.Grafana.dashboard(Reporter, visible_variables: 2)
      tags = tag_variables(dashboard)

      assert length(Enum.filter(tags, &(&1["hide"] == 0))) == 2
      assert Enum.any?(tags, &(&1["hide"] == 2)), "expected some variables to be hidden"

      # Hidden is not absent: a query naming a variable that does not exist
      # leaves `$foo` unresolved and the panel renders nothing.
      all = Enum.join(exprs(dashboard), "\n")

      for variable <- tags do
        assert all =~ "#{variable["name"]}=~\"$#{variable["name"]}\""
      end
    end

    test "the most widely shared labels are the visible ones" do
      dashboard = Caliper.Grafana.dashboard(Reporter, visible_variables: 1)

      [visible] = dashboard |> tag_variables() |> Enum.filter(&(&1["hide"] == 0))

      # Counted by exported label key, which is what the variable is named
      # after — two tags can sanitize to the same label.
      counts =
        Reporter
        |> Caliper.Reporter.build_metrics([])
        |> Enum.flat_map(fn metric -> Enum.map(metric.tags, &Caliper.Naming.label_key/1) end)
        |> Enum.reject(&(&1 in ["job", "instance"]))
        |> Enum.frequencies()

      best = counts |> Map.values() |> Enum.max()
      assert counts[visible["name"]] == best
    end

    defp tag_variables(dashboard) do
      Enum.filter(dashboard["templating"]["list"], fn v ->
        v["type"] in ["custom", "query"] and v["name"] not in ["job", "instance"]
      end)
    end
  end

  describe "unit mapping" do
    test "maps Caliper units onto Grafana unit ids" do
      cases = [
        {:second, "s"},
        {{:native, :millisecond}, "ms"},
        {:microsecond, "µs"},
        {:nanosecond, "ns"},
        {:byte, "bytes"},
        {:megabyte, "decmbytes"},
        {:percent, "percent"},
        {:ratio, "percentunit"},
        {:celsius, "celsius"},
        {:unit, "short"},
        {:count, "short"}
      ]

      for {unit, expected} <- cases do
        assert PromQL.unit(gauge(unit)) == expected, "#{inspect(unit)} should map to #{expected}"
      end
    end

    test "rates of unitless counters are per-second operations" do
      assert PromQL.rate_unit(gauge(:unit)) == "ops"
      assert PromQL.rate_unit(gauge(:byte)) == "Bps"
      assert PromQL.rate_unit(gauge(:second)) == "s"
    end

    defp gauge(unit) do
      Metric.compile(%Metric{name: [:sample], kind: :gauge, unit: unit, doc: "Sample"})
    end
  end

  describe "JSON output" do
    test "pretty and compact forms decode identically", %{dashboard: dashboard} do
      pretty = Grafana.to_json(dashboard)
      compact = Grafana.to_json(dashboard, pretty: false)

      assert pretty =~ "\n"
      refute compact =~ "\n"
      assert JSON.decode!(pretty) == JSON.decode!(compact)
      assert JSON.decode!(pretty) == dashboard
    end

    # Every dashboard Grafana provisions, not a fixture: a committed file that
    # nothing regenerates is exactly the drift this library exists to avoid.
    # These are produced by `mix caliper.dashboard` from `examples/demo`, and
    # CI re-runs that generator with `--check`.
    test "every provisioned dashboard is valid JSON with panels" do
      dir = Path.join([__DIR__, "..", "docker", "grafana", "dashboards"])
      paths = Path.wildcard(Path.join(dir, "*.json"))

      assert paths != [], "no dashboards provisioned in #{dir}"

      for path <- paths do
        decoded = path |> File.read!() |> JSON.decode!()
        name = Path.basename(path)

        assert decoded["uid"], "#{name} has no uid"
        assert decoded["panels"] != [], "#{name} has no panels"

        assert Enum.any?(decoded["panels"], &(&1["type"] == "heatmap")),
               "#{name} has no heatmap, so no histogram is charted"
      end
    end
  end

  defp overlap?(a, b) do
    a["x"] < b["x"] + b["w"] and b["x"] < a["x"] + a["w"] and
      a["y"] < b["y"] + b["h"] and b["y"] < a["y"] + a["h"]
  end
end
