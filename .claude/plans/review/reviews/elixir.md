# Code Review: caliper v0.4.0..HEAD — Elixir/OTP correctness & idioms

## Summary

- **Status**: ❌ Needs Rework (two blockers, both in the new renderers, both silent)
- **Issues Found**: 15 (2 blockers, 6 warnings, 7 suggestions)

Scope: `lib/caliper/sink/{push,transport,kafka,pubsub,otlp}.ex`,
`lib/caliper/point.ex`, `lib/caliper/avro/{schema,encode}.ex`,
`lib/caliper/otlp/{encode,json}.ex`,
`lib/caliper/integrations/{brod,grpc,pubsub_grpc}.ex`.

Both blockers share one root cause: `Caliper.Point.build/6` re-derives a label
list from the raw `series.tags` tuple, and the two new renderers consume that
instead of the already-normalised representations (`series.labels` /
`series.attrs`) the Prometheus and OTLP-proto paths use. Everything the review
brief flagged as suspect — zigzag/varint, union indexes, block framing, the OCF
header, the `has_key?` guard, `chunk/2`'s off-by-one, `request/3` with an empty
metric list — checked out correct; see "Verified correct".

---

## Critical Issues

### 1. BLOCKER — `:otlp_json` and `:avro` silently drop every global tag

`lib/caliper/point.ex:130`, consumed at `lib/caliper/otlp/json.ex:153,161` and
`lib/caliper/avro/encode.ex:55`

```elixir
# lib/caliper/point.ex:125-135
defp build(metric, kind, series, start, time, value) do
  %{
    ...
    labels: Enum.zip(metric.tags, Tuple.to_list(series.tags)),
```

`global_tags` and `resource` are two different reporter options
(`lib/caliper/registrar.ex:85-86`) and are carried on two different channels.
A series row is `{series_id, metric_id, handle, tags, label_iodata,
otlp_attrs}` (`lib/caliper/registrar.ex:207`), and **both** pre-rendered forms
include the globals:

- `render_labels/3` → `globals ++ pairs` (`registrar.ex:224-233`)
- `otlp_attrs/3` → `globals ++ user` (`registrar.ex:239-249`)

`series.tags` is the raw per-series *values tuple only* — globals were never in
it. So `point.labels` is user tags and nothing else, and:

| renderer | attribute source | globals present |
|---|---|---|
| Prometheus | `series.labels` (`sink/prometheus.ex:84`) | ✅ |
| OTLP proto | `series.attrs` (`otlp/encode.ex:60-69`) | ✅ |
| **OTLP JSON** | `point.labels` (`otlp/json.ex:153,161`) | ❌ |
| **Avro** | `point.labels` (`avro/encode.ex:55`) | ❌ |

Failure mode: a reporter configured with
`global_tags: [env: "prod", region: "us-east-1"]` exports those attributes over
HTTP/protobuf and omits them over Kafka/Pub-Sub whenever `encoding: :otlp_json`
or `:avro` is selected. Nothing warns — the payload is structurally valid and
the data points carry the right numbers under the wrong (fewer) attributes. A
consumer grouping by `name + attributes` then merges series that were meant to
be distinct: prod and staging, or two regions, sum into one series. This is
exactly the "wrong numbers, silently" class that `Caliper.Point` was extracted
to prevent, and it is also the one place where the extraction's own premise —
"the keys live on the metric" (`point.ex:121-124`) — is incomplete, because the
globals live on the registrar.

Fix at the source, in `build/6`, so all three encodings share it (the globals
are already on `Caliper.Registrar`'s state and could be threaded onto the
snapshot once per export rather than per point). Patching `json.ex` and
`encode.ex` separately would recreate the duplication this module exists to
remove.

A regression test is cheap and currently absent: no test in
`test/encoding_test.exs` or `test/sink_push_test.exs` configures
`global_tags:`, which is why CI is green.

### 2. BLOCKER — the new renderers use `to_string/1` where the library has a total `Naming.to_str/1`; a tuple/map/pid tag value crashes the export loop

`lib/caliper/otlp/json.ex:161-165`, `lib/caliper/avro/encode.ex:171,192`

```elixir
# otlp/json.ex:161
defp attributes(pairs) do
  for {k, v} <- pairs do
    %{"key" => to_string(k), "value" => %{"stringValue" => to_string(v)}}
```

```elixir
# avro/encode.ex:192
Enum.map(pairs, fn {k, v} -> [string(to_string(k)), string(to_string(v))] end),
```

Caliper already owns the normaliser for this: `Caliper.Naming.to_str/1`
(`lib/caliper/naming.ex:172-187`) is **total** — binaries, `nil` → `""`,
booleans, atoms, integers, floats, lists joined with `","`, and
`to_str(value), do: inspect(value)` for everything else. It is what
`render_labels/3` and `otlp_attrs/3` run every tag value through at series
registration, so Prometheus and OTLP-proto survive any term.

`to_string/1` is `String.Chars`, which is strictly narrower:

| tag value | `Naming.to_str/1` (prom, proto) | `to_string/1` (json, avro) |
|---|---|---|
| `{:a, :b}`, `%{}`, a pid, a ref | `"{:a, :b}"` … | **raises `Protocol.UndefinedError`** |
| `[:a, :b]` | `"a,b"` | **raises `ArgumentError`** |
| `[104, 105]` | `"104,105"` | `"hi"` — silently different |

The raise lands inside `Push.export/1` (`sink/push.ex:157-174`), which has no
`rescue` and no `catch`. The GenServer dies, which costs more than the one
export:

1. `state.prev` is lost. Under `temporality: :delta`, `prev == %{}` on restart
   means the next export emits each series' **entire cumulative value as one
   delta** — a counter at 10M reports a 10M spike. The crash path produces
   exactly the corruption the checkpoint rule protects against.
2. The offending tag value is still there next tick, so this repeats every
   `export_interval`. `Caliper.Reporter` supervises `:rest_for_one`
   (`lib/caliper/reporter.ex:48`), so once `max_restarts` is exceeded the
   reporter goes and the application supervisor above it follows — the
   "a sink must NEVER take the application down" rule, broken by a tag value.

Reachability is not speculative: nothing validates a tag value's type at
record time precisely *because* `Naming.to_str/1` is total, and a user `fun:`
extractor returning `{:ok, "x"}` or a `%Plug.Conn{}` field that is a tuple is
an ordinary mistake. The in-tree integrations are all careful (see "Verified
correct"), so this needs a user extractor or a raw `Caliper.inc/3` tag — still
an afternoon, not a decade.

Fix is one word in three places: `Naming.to_str/1` instead of `to_string/1`
(including `Avro.Encode.string/1`'s fallback at `encode.ex:171` and the
`snapshot.resource` values at `encode.ex:31` / `json.ex:57`). It also removes
the charlist divergence in the table above, which is a second, quieter
correctness bug: the same metric renders `hi` in Avro and `104,105` in
Prometheus.

---

## Warnings

### 3. WARNING — delta histograms report lifetime `min`/`max`, not the window's

`lib/caliper/point.ex:202-215`

`subtract/2` recomputes `count`, `sum`, `zero_count`, `negative_count`,
`underflow`, `overflow` and `buckets`, and passes `min`/`max` through from
`current` untouched. Under `temporality: :delta` that contradicts the OTLP data
model, where a delta point's `min`/`max` describe *that point's* window. A
process that saw one 30 s request at startup reports `max: 30_000` on every
delta window for the rest of its life, so a "worst latency this minute" panel
is pinned to an event from hours ago and never recovers.

`min`/`max` genuinely cannot be derived by subtraction, so this is a choice
rather than an oversight — but all three options beat emitting the wrong
semantics silently:

- omit them under `:delta` — a two-line change in `subtract/2`, and both new
  encoders already handle `nil` (`json.ex:143-150` `put_bounds/2`,
  `avro/encode.ex:178-179` `optional_double/1`);
- or approximate from the delta buckets (first/last non-zero bound);
- or document the deviation in the sink docs next to the temporality note.

Cumulative is unaffected.

### 4. WARNING — `envelope_allowance/0` is an unmeasured 4096-byte constant

`lib/caliper/sink/push.ex:273`, used at `push.ex:243`

`chunk/2` sizes payloads as `max_bytes - 4096` and never measures the real
envelope. For OTLP/JSON that envelope is `Json.request/3`
(`otlp/json.ex:54-65`), where each resource attribute renders as
`{"key":"…","value":{"stringValue":"…"}}` — 44 bytes of punctuation plus key
and value. Resource attributes are user-supplied; a deployment carrying k8s
pod labels, a long `service.instance.id`, a git SHA and a few `deployment.*`
keys reaches 4 KB at roughly 40 attributes, and nothing warns.

Past that point the payload exceeds the broker limit and **every** export fails
forever — a permanent failure wearing a transient failure's clothes (Kafka
`message_too_large`, Pub/Sub `INVALID_ARGUMENT`), collapsed by `report/2` into
one log line every five minutes.

This is cheap to make exact rather than generous: `envelope/3` is already built
per chunk and re-encodes the resource every time, so measuring
`IO.iodata_length(envelope([], resource, state))` once per export and passing
it into `chunk/2` costs one extra encode of an empty request and deletes the
guess. The comment at `push.ex:270-272` claims "the OTLP/JSON envelope is the
largest of the three and still well inside this" — that holds for the scope
name and version, which are fixed, but not for the resource, which is not.

### 5. WARNING — `Caliper.Sink.PubSub.Transport.send/2` has no `:exit` guard, unlike Kafka's

`lib/caliper/sink/pubsub.ex:131-145` vs `lib/caliper/sink/kafka.ex:172-183`

Kafka's transport catches `:exit` explicitly ("a producer that is restarting
exits the caller rather than returning"). Pub/Sub makes a structurally similar
call with no guard. Verified against the vendored dep rather than assumed:

- `GrpcConnectionPool.with_channel/2` is exit-free — "zero GenServer calls",
  reads ETS directly and has a `rescue`
  (`deps/grpc_connection_pool/lib/grpc_connection_pool/pool.ex:19,177-188`).
  So the pool-not-started case really does come back as `{:error, _}`, as the
  `.dialyzer_ignore.exs` entry assumes.
- But `PubsubGrpc.Client.run/2`
  (`deps/pubsub_grpc/lib/pubsub_grpc/client.ex:96-104`) converts an exit to
  `{:error, %Error{code: :unavailable}}` **only** when the call message matches
  one of the Gun `ConnectionProcess` shapes (`client.ex:106-130`), and
  otherwise does `:erlang.raise(:exit, exit_reason, __STACKTRACE__)` —
  deliberately, by its own comment.

`grpc_connection_pool` supports both the Gun and Mint adapters
(`deps/grpc_connection_pool/lib/grpc_connection_pool/worker.ex:4,326-328`), and
the `connection_process_call?/1` clauses are Gun's message set. So on a
Mint-adapter pool, a connection-process exit mid-publish is re-raised and
reaches `send/2` unguarded, with the crash consequences described in blocker 2
(lost `prev` → delta spike; repeated crash → `rest_for_one` cascade). The
exposure is narrower than Kafka's, the mitigation is the same three lines, and
the asymmetry between two sibling transports is the defect regardless of which
adapter is in play.

### 6. WARNING — a transport that dies after a successful `init/1` is never re-initialised

`lib/caliper/sink/push.ex:96-105,148-155`

`connect/1` has one clause, `%{transport_state: nil}`, and the only thing that
ever produces a `nil` `transport_state` is `init/1`. Nothing sets it back to
`nil`. The lazy-retry path therefore covers exactly one scenario — "the backend
was down at boot" — and not "the backend was up at boot and what `init/1`
acquired has since gone".

Concretely for Kafka: `ensure_client/2` (`sink/kafka.ex:216-230`) starts a
`brod` client under `brod_sup` and records `owns_client?: true`. If that client
terminates — its own supervisor exceeding restart intensity, or someone calling
`:brod.stop_client/1` — the client id is unregistered, `produce_sync/5` returns
`{:error, :client_down}` (or exits, caught) forever, and `ensure_client/2` is
never called again. The sink reports one fault every five minutes and never
recovers without an application restart, which is the opposite of what the
`init/1` comment promises.

Re-running `init/1` after N consecutive identical faults closes it; the counter
it needs already exists in `state.fault` (`push.ex:296-314`).

### 7. WARNING — `terminate/2` runs a full network export with no shutdown budget

`lib/caliper/sink/push.ex:130-140`, `child_spec/1` at `push.ex:29-35`

`child_spec/1` sets only `:id` and `:start`, so `:shutdown` defaults to 5000 ms
for a worker. `terminate/2` then runs a complete `export/1`: snapshot, encode,
and one *blocking send per chunk*, each with the transport's own timeout (OTLP
`:timeout` defaults to 10_000 — `sink/otlp.ex:101-115`; `brod.produce_sync/5`
is called with no bound; Pub/Sub's is whatever the caller passed). A multi-chunk
export against a slow backend therefore reliably overruns 5 s: the supervisor
brutal-kills the process mid-send, the final flush is lost anyway, and every
deploy has paid five extra seconds in `Application.stop/1`.

Two separable fixes: declare `shutdown:` in `child_spec/1` so the budget is
explicit and exceeds one send timeout; and bound the shutdown export (a single
chunk, or a deadline) — under `:delta` the shutdown export cannot commit
anything anyway, since `commit/3`'s result is discarded one line later.

Shutdown *ordering* is fine: sinks are appended last in the reporter's child
list (`reporter.ex:46`), so reverse-order shutdown stops them while the store
they read is still alive — worth keeping that comment near `sink_children/2`,
because `terminate/2` silently depends on it.

### 8. WARNING — `PubsubGrpc.status/1` reports an unclassifiable result as `:ok`

`lib/caliper/integrations/pubsub_grpc.ex:285-288`

```elixir
def status(%{result: :ok}), do: :ok
def status(%{result: {:error, _}}), do: :error
# `classify/1` returns a bare `:unknown` for an unrecognised return shape.
def status(_metadata), do: :ok
```

The fallback catches precisely the case the comment names — `result: :unknown`,
the shape the library *could not classify* — and books it as a success.
`error_code/1` is consistent about this (`:none`), so an unclassifiable call is
indistinguishable from a healthy one in both tags, and an upstream change in
return shape would surface as a flat 100% success rate rather than as a visible
gap. `:unknown` is already in `@error_codes`; `status`'s domain is
`[:ok, :error]`, so `:error` is the honest mapping.
`Caliper.Integrations.GRPC.status/1` (`integrations/grpc.ex:362`) gets this
right — unrecognised folds to `"unknown"`, not to a success.

---

## Suggestions

### 9. SUGGESTION — `chunk([], n)` yields one empty chunk

`lib/caliper/sink/push.ex:242-266`

With an empty list the reduce returns `{[], [], 0}` and the tail
`Enum.reverse([Enum.reverse(current) | chunks])` gives `[[]]` — one chunk with
no metrics, i.e. one empty OTLP request (or, for `:ocf`, a container with a
zero-object block). `export/1`'s `[] ->` clause means it is unreachable today,
but `chunk/2` is `@doc false`-public and test-called; `def chunk([], _), do:
[]` makes it total on its own terms. The splitting logic itself is correct —
see "Verified correct".

### 10. SUGGESTION — `chunk/2`'s packing branch is effectively untested

`test/sink_push_test.exs:98,123,131`

Every chunking test picks a budget the 4096-byte allowance swallows:
`max_payload_bytes: 4_100` → budget 4; `Push.chunk(metrics, 100)` →
`max(100 - 4096, 1)` = 1; `chunk(metrics, 4_200)` → 104 against 50/10000/50-byte
metrics. In all three, every metric lands alone or trivially, so the
`true -> {chunks, [metric | current], size + metric_size}` branch — the one that
actually packs several metrics into one request, and the one where an
off-by-one would live — is never exercised with more than one metric in a
chunk. A case with `max_bytes: 4096 + 300` and three 100-byte metrics
(expecting `[[a, b, c]]`) plus one at the boundary (`size + metric_size ==
budget` must still pack) would cover it. Same `4096` constant, same root as
warning 4.

### 11. SUGGESTION — `Schema.json/0` re-encodes a compile-time constant on every `:ocf` frame

`lib/caliper/avro/schema.ex:147`, called from `lib/caliper/avro/encode.ex:133`

`def json, do: JSON.encode!(@schema)` is a full encode of a nested ~1.5 KB map,
run once per chunk per export, forever, for a value that cannot change.
`@json JSON.encode!(@schema)` at compile time (or `:persistent_term`) removes
it; the surrounding `long(…)`/`string(…)` header prefix is invariant too and
could be one precomputed iolist. Minor in absolute terms, but it is allocation
on a path whose whole justification is avoiding re-encoding (`push.ex:230-232`).

### 12. SUGGESTION — `init/1` traps exits but has no `{:EXIT, _, _}` clause

`lib/caliper/sink/push.ex:54`

`Process.flag(:trap_exit, true)` is correct — it is what makes `terminate/2`
run on supervisor shutdown — but no `handle_info/2` clause matches
`{:EXIT, pid, reason}`, so any transport that links a process to the caller
falls into `GenServer`'s default handler and is logged as an unexpected
message. Neither current transport links (brod clients live under `brod_sup`,
`:httpc` under its own profile), so this is latent — but an explicit clause
documents that, and is the natural home for clearing `transport_state` per
warning 6.

### 13. SUGGESTION — three copies of "reduce a reason to a stable signature"

`lib/caliper/sink/push.ex:108-111`, `lib/caliper/sink/kafka.ex:202-203`,
`lib/caliper/sink/otlp.ex:177-183`

Three near-identical `class/1` helpers. Given that `Caliper.Sink.Push` exists
specifically to stop copying the checkpoint rule three times, signature
classification is the next thing on the same trajectory — and `Transport`'s
typedoc already states the contract it must satisfy
(`sink/transport.ex:20-29`), so a `Transport.signature/1` would put the rule
next to its specification.

### 14. SUGGESTION — `ensure_httpc/0` is a two-clause `case` over an open return

`lib/caliper/sink/otlp.ex:184-191`

```elixir
case :inets.start(:httpc, profile: @profile) do
  {:ok, _pid} -> :ok
  {:error, {:already_started, _}} -> :ok
end
```

Any other `{:error, reason}` is a `CaseClauseError` raised out of
`Transport.init/1`. `Push.connect/1` matches on `{:error, reason}` and does not
rescue, so the exception propagates from `init/1` and the sink fails to start,
taking the reporter's supervisor with it at boot — the outcome the lazy-connect
design exists to avoid, and the `Transport` callback already has an
`{:error, term()}` channel to report it on instead. (Also: `:httpc` has no
`close/1`, so the profile outlives the sink. Harmless, but asymmetric with
Kafka's `owns_client?` teardown.)

### 15. SUGGESTION — version not bumped

`mix.exs:4` — still `@version "0.4.0"` while the diff is `v0.4.0..HEAD` and
adds three sinks, two encoders and three integrations. Presumably deliberate
pre-release sequencing; noted so it is not forgotten at publish time.

---

## Verified correct (checked against source, no action)

Recorded only because each was named as suspect in the brief and each took real
reading to clear:

- **Avro primitives** (`avro/encode.ex:155-192`): zigzag is `2n` / `-2n-1`;
  varint is little-endian 7-bit groups with the continuation bit. `zigzag/1`
  cannot produce a negative, so `varint/1`'s `value < 0x80` base clause is
  safe. Enum values are `int`-encoded (zigzag) per spec. Union branch indexes
  are `long`-encoded — the comment at `encode.ex:64-66` is right that a bare
  varint would make branch 1 decode as `-1`. Array and map blocks are
  `count, items…, 0`, with a bare `0` when empty, which is both spec-correct
  and self-delimiting — the property that makes datum concatenation legal. The
  OCF header is `"Obj", 1, {2-entry meta map, 0}, sync, count, size, body,
  sync`, with `bytes` (not `string`) for the schema value: correct.
- **`double/1` on integers** (`avro/encode.ex:164-165`): the `is_float` clause
  takes floats; integers go through `value * 1.0`. Correct for every value a
  histogram `sum`, `min`, `max` or bound can hold. The ArithmeticError on a
  value above the float range needs an integer sum over ~1.8e308 — not
  reachable from a counter. Non-numeric input is covered by blocker 2 instead.
- **Record field order** (`avro/encode.ex:43-58` vs `avro/schema.ex:52-123`):
  matches field-for-field including both histogram records; `@kinds`
  (`SUM:0, GAUGE:1, HISTOGRAM:2, EXPONENTIAL_HISTOGRAM:3`) and
  `@temporalities` (`CUMULATIVE:0, DELTA:1`) match the enum symbol order;
  `union_index/1` (`null:0, long:1, double:2, histogram:3, exp_histogram:4`)
  matches the union's branch order. `counts` is one longer than `bounds`
  (`point.ex:176-189` keeps `:infinity`'s count and drops its bound), as the
  schema documents.
- **`Json.request/3` with an empty metric list** (`otlp/json.ex:54-65`):
  `Enum.intersperse([], ?,)` is `[]`, so it renders `"metrics":[]` — valid
  JSON, no trailing comma, no missing bracket. `?,` as a bare integer is valid
  iodata.
- **Protobuf-JSON mapping** (`otlp/json.ex:105-166`): every int64 field is a
  string — `startTimeUnixNano`, `timeUnixNano`, `count`, `zeroCount`,
  `bucketCounts`, `asInt`; every double/int32 is a number — `asDouble`, `sum`,
  `min`, `max`, `explicitBounds`, `scale`, `offset`. Field names are
  lowerCamelCase throughout. `put_bounds/2` omitting absent `min`/`max` rather
  than sending `0` is right (see warning 3 for the delta semantics).
- **`chunk/2`'s splitting** (`push.ex:242-266`): `current == []` is reachable
  only on the first element (every other branch leaves `current` non-empty), so
  the first clause is the oversized-single-metric guard and nothing else;
  `size + metric_size > budget` has the right strictness (a chunk exactly
  filling the budget still packs); an oversized metric does go out alone, as
  documented. `measure/1` is `IO.iodata_length/1`, so all three encodings
  measure the bytes that will actually be sent, not an estimate.
- **The `delta == 0 and Map.has_key?` guard** (`point.ex:85`): correct, and the
  `Map.has_key?` half is load-bearing — a first observation of literal zero
  would otherwise be suppressed on every export forever.
- **`prev` is bounded** (`point.ex:44-56`): rebuilt from the current snapshot
  each export via `map_reduce` into a fresh `%{}`, one entry per live series,
  so it is bounded by cardinality and not by outage length — the moduledoc
  claim holds. Gauges correctly never enter it (`point.ex:64-67`). Series
  cannot vanish and reappear either (counters are cumulative; a histogram reads
  `:empty` only at `count: 0`, `snapshot.ex:104-109`), so the rebuild cannot
  resurrect a stale checkpoint and double-count.
- **Histogram scaling**: `scaled/2` multiplies only `sum`/`min`/`max`, and
  `le` bounds come from `prom_view`, which is pre-built in *export* units
  (`histogram.ex:144-152`, plus the `log2(export_scale)` bias folded into the
  exponential index at `histogram.ex:160-167`). So `le_buckets(read, 1)`
  ignoring its scale argument is consistent with the Prometheus sink
  (`prometheus.ex:84,92`), not a unit mismatch — I went looking for a
  double-scale bug here and there isn't one. `subtract_lists/2`'s `zip_with`
  cannot truncate, because both bucket lists are the same metric's dense
  `:atomics` array at fixed `n_buckets`.
- **No process-dictionary use** anywhere in `lib/` (`Process.put`,
  `Process.get`, `:erlang.put`, `:erlang.get`): zero matches. The gRPC
  integration's doc discusses the *adapter's* process dictionary, which the
  library reads, not Caliper.
- **Timer discipline** (`push.ex:142`): `schedule/1` runs in `init/1` and in
  `handle_info(:export, _)` only — `handle_call(:flush, …)` deliberately does
  not, so a flush cannot leave a second timer behind.
- **Encoder dispatch is exhaustive**: `Metric.kind` is a closed
  `:counter | :sum | :gauge | :histogram` (`metric.ex:23`, `builder.ex:23`), so
  `Json.body/3` and `Encode.wrap/3` cover every case; neither can raise a
  `FunctionClauseError`.
- **Integration tag extractors** are all total: every public extractor in all
  three modules has a catch-all clause and guards its happy path (`is_binary`,
  `is_integer`, `in @closed_set`), and none calls a raising function —
  including `GRPC.status/1`, which avoids `GRPC.Status.code_name/1` precisely
  because it raises outside 0..16, and matches `%{__struct__:
  GRPC.Client.Stream}` structurally rather than with a struct pattern, which is
  the right call for an optional dependency. Unbounded-value check:
  `service`/`method` are bounded by compiled protos, `topic`/`subscription`
  fold to `__other__` outside a declared list, `partition` is pinned to `"all"`
  unless opted in — each with a `max_series` cap behind it.
- **`PubsubGrpc.status_of/1`'s rescue claim** (`integrations/pubsub_grpc.ex:359`)
  is accurate: `GrpcConnectionPool.Pool.status/1` does rescue internally
  (`deps/grpc_connection_pool/lib/grpc_connection_pool/pool.ex:233-262`), so
  the poller cannot be crashed by an absent pool. `pool_size/1`,
  `pool_in_flight/1` and `pool_health/1` additionally fall through a
  `_ -> []`/`nil` branch when `Code.ensure_loaded?/1` fails.
- **`.dialyzer_ignore.exs`** entries are each justified against a named
  upstream contract, and `list_unused_filters: true` keeps them from going
  stale — the `pattern_match_cov` entry for `sink/pubsub.ex` documents a real
  spec/behaviour divergence rather than masking a warning.
