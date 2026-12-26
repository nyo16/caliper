defmodule Caliper.Integrations.PhoenixLiveView do
  @moduledoc """
  LiveView lifecycle metrics: `mount`, `handle_params` and `handle_event`.

      integration Caliper.Integrations.PhoenixLiveView

  Every metric is tagged with `view`, taken straight from `socket.view` — a
  module atom, kept as an atom all the way to the series, where it is rendered
  once without its `Elixir.` prefix. prom_ex runs `Atom.to_string/1` plus
  `String.trim_leading/2` per metric per event to get the same string.

  `handle_event` is additionally tagged with the client event name, which is
  the one tag here an attacker (or a `phx-value-*` typo) can grow, so it is
  capped by `:max_series`.

  Each lifecycle stage reports its own metric family because each is a separate
  telemetry event; a stage that raises is counted separately from one that
  returns, since Phoenix reports those on different events too.

  ## Options

    * `:duration_unit` — `:millisecond` (default), `:second`, `:microsecond`
    * `:max_series` — cardinality cap per metric, default `500`
  """

  use Caliper.Integration,
    name: :live_view,
    requires: Phoenix.LiveView,
    prefix: [:live_view]

  option(:duration_unit, default: :millisecond, doc: "Exported duration unit.")
  option(:max_series, default: 500, doc: "Cardinality cap per metric.")

  event [:phoenix, :live_view, :mount, :stop] do
    tag(:view, from: [:socket, :view])

    counter(:mounts,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "LiveView mounts completed."
    )

    histogram(:mount_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in mount/3."
    )
  end

  event [:phoenix, :live_view, :mount, :exception] do
    tag(:view, from: [:socket, :view])
    tag(:kind, values: [:error, :exit, :throw])

    counter(:mount_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "LiveView mounts that raised."
    )
  end

  event [:phoenix, :live_view, :handle_params, :stop] do
    tag(:view, from: [:socket, :view])

    counter(:handle_params,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "handle_params/3 callbacks completed."
    )

    histogram(:handle_params_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in handle_params/3, which runs on every live navigation."
    )
  end

  event [:phoenix, :live_view, :handle_params, :exception] do
    tag(:view, from: [:socket, :view])
    tag(:kind, values: [:error, :exit, :throw])

    counter(:handle_params_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "handle_params/3 callbacks that raised."
    )
  end

  event [:phoenix, :live_view, :handle_event, :stop] do
    tag(:view, from: [:socket, :view])
    tag(:event)

    counter(:events,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Client events handled."
    )

    histogram(:event_duration,
      measure: :duration,
      unit: {:native, Keyword.fetch!(opts, :duration_unit)},
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Time spent in handle_event/3, which blocks the client until it returns."
    )
  end

  event [:phoenix, :live_view, :handle_event, :exception] do
    tag(:view, from: [:socket, :view])
    tag(:event)
    tag(:kind, values: [:error, :exit, :throw])

    counter(:event_exceptions,
      max_series: Keyword.fetch!(opts, :max_series),
      doc: "Client events whose handler raised."
    )
  end
end
