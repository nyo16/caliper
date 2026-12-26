# Warnings caused by third-party specs that contradict the library's own
# runtime behaviour. Each entry names the upstream contract and why the code
# here is right anyway — an entry without that justification should be a code
# fix instead.
[
  # `Cachex.stats/2` is spec'd as `{status, map()}` (deps/cachex/lib/cachex.ex),
  # but its implementation returns `{:error, :stats_disabled}`
  # (deps/cachex/lib/cachex/actions/stats.ex:24) and `{:error, :no_cache}`
  # (deps/cachex/lib/cachex/services/overseer.ex:150). Dialyzer believes the
  # public spec, concludes the error reason is always a map, and so declares
  # the atom clauses unreachable.
  #
  # Those clauses are what tell an operator *how* to switch statistics on —
  # and the answer differs between Cachex v3 (`stats: true`) and v4 (a named
  # `Cachex.Stats` hook), which is the whole reason the hint exists. Deleting
  # them to satisfy a wrong spec would remove the only actionable part of the
  # warning.
  {"lib/caliper/integrations/cachex.ex", :pattern_match},
  {"lib/caliper/integrations/cachex.ex", :unused_fun}
]
