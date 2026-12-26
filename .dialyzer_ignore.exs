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
  {"lib/caliper/integrations/cachex.ex", :unused_fun},

  # `PubsubGrpc.publish/4` is spec'd as returning `{:error, Error.t()}`, so
  # dialyzer proves the `%{code: _}` clause always matches and declares the
  # remaining clauses of `signature/1` unreachable.
  #
  # They are the fault-collapsing path: if a future version ever returns a
  # bare reason — `classify/1` upstream already synthesizes
  # `{:error, :unknown}` for an unrecognised shape — the fallback yields a
  # usable signature instead of crashing the sink's export loop. A metrics
  # exporter must not take itself down over the shape of someone else's
  # error term.
  {"lib/caliper/sink/pubsub.ex", :pattern_match_cov}
]
