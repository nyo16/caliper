# Consolidated Review — Caliper `v0.4.0..HEAD`

**Inputs**: 4 files (`elixir.md`, `testing.md`, `security.md`, `deploy.md`), ~22k tokens
**Strategy**: Compress (blockers/warnings preserved in full; suggestions grouped; verified-correct condensed)
**Agents**: `ElixirReview` (OTP/correctness), `TestingReview` (test suite), `SecurityReview` (credentials/DoS/docker), `DeployReview` (stack, CI, build — Docker actually executed)

---

## Summary

| Severity | Count | Source breakdown |
|---|---|---|
| **BLOCKER** | 2 | elixir 2 |
| **WARNING** | 21 | elixir 6, testing 10, security 2, deploy 3 |
| **SUGGESTION** | 30 (+2 pre-existing, noted not analysed) | elixir 7, testing 12, security 3, deploy 8 |

**Overall status: ❌ Needs rework.** Both blockers are in the new renderers, both are silent
(valid payload, wrong data), and both share one root cause: `Caliper.Point.build/6` re-derives
labels from the raw `series.tags` tuple instead of consuming the already-normalised
`series.labels` / `series.attrs` that the Prometheus and OTLP-proto paths use.

**Cross-agent agreement (HIGH CONFIDENCE)** — 2 findings flagged independently by two agents:
W4+W11 (chunking allowance / its untested branch) and W18 (docker ports on all interfaces).

**Severity disagreement to settle**: docker port publishing is a **WARNING** for
`SecurityReview` (anonymous Grafana Admin + unauthenticated Prometheus write/reload on the LAN)
and a **SUGGESTION** for `DeployReview` (`S5`: "matches the pre-existing style, so not a
regression"). Both labels are preserved below; the higher one should drive the decision.

---

## Blockers

### B1 — BLOCKER — `:otlp_json` and `:avro` silently drop every global tag
*(ElixirReview #1)*

**Location**: `lib/caliper/point.ex:130`, consumed at `lib/caliper/otlp/json.ex:153,161` and
`lib/caliper/avro/encode.ex:55`

```elixir
# lib/caliper/point.ex:125-135
defp build(metric, kind, series, start, time, value) do
  %{..., labels: Enum.zip(metric.tags, Tuple.to_list(series.tags)),
```

`global_tags` and `resource` are two different reporter options
(`lib/caliper/registrar.ex:85-86`) carried on two different channels. A series row is
`{series_id, metric_id, handle, tags, label_iodata, otlp_attrs}` (`registrar.ex:207`), and
**both** pre-rendered forms include the globals — `render_labels/3` → `globals ++ pairs`
(`registrar.ex:224-233`), `otlp_attrs/3` → `globals ++ user` (`registrar.ex:239-249`).
`series.tags` is the raw per-series *values tuple only*; globals were never in it. So
`point.labels` is user tags and nothing else:

| renderer | attribute source | globals present |
|---|---|---|
| Prometheus | `series.labels` (`sink/prometheus.ex:84`) | ✅ |
| OTLP proto | `series.attrs` (`otlp/encode.ex:60-69`) | ✅ |
| **OTLP JSON** | `point.labels` (`otlp/json.ex:153,161`) | ❌ |
| **Avro** | `point.labels` (`avro/encode.ex:55`) | ❌ |

**Failure mode**: a reporter with `global_tags: [env: "prod", region: "us-east-1"]` exports
those attributes over HTTP/protobuf and omits them over Kafka/Pub-Sub whenever
`encoding: :otlp_json` or `:avro` is selected. Nothing warns — the payload is structurally
valid and the data points carry the right numbers under the wrong (fewer) attributes. A
consumer grouping by `name + attributes` then merges series meant to be distinct: prod and
staging, or two regions, sum into one series. This is exactly the "wrong numbers, silently"
class `Caliper.Point` was extracted to prevent, and the one place where the extraction's own
premise — "the keys live on the metric" (`point.ex:121-124`) — is incomplete, because the
globals live on the registrar.

**Fix**: at the source, in `build/6`, so all three encodings share it (globals are already on
`Caliper.Registrar`'s state and could be threaded onto the snapshot once per export rather than
per point). Patching `json.ex` and `encode.ex` separately would recreate the duplication this
module exists to remove.

**Why CI is green**: no test in `test/encoding_test.exs` or `test/sink_push_test.exs` configures
`global_tags:`. A regression test is cheap and currently absent.

*Related*: DeployReview W16 (below) is the downstream cousin — all three push sinks emit
byte-identical resource attributes, so transports are indistinguishable at the exposition
endpoint.

### B2 — BLOCKER — new renderers use `to_string/1` where the library has a total `Naming.to_str/1`; a tuple/map/pid tag value crashes the export loop
*(ElixirReview #2)*

**Location**: `lib/caliper/otlp/json.ex:161-165`, `lib/caliper/avro/encode.ex:171,192`

```elixir
# otlp/json.ex:161
%{"key" => to_string(k), "value" => %{"stringValue" => to_string(v)}}
# avro/encode.ex:192
Enum.map(pairs, fn {k, v} -> [string(to_string(k)), string(to_string(v))] end)
```

Caliper already owns the normaliser: `Caliper.Naming.to_str/1` (`lib/caliper/naming.ex:172-187`)
is **total** — binaries, `nil` → `""`, booleans, atoms, integers, floats, lists joined with
`","`, and `inspect(value)` for everything else. It is what `render_labels/3` and `otlp_attrs/3`
run every tag value through at series registration, so Prometheus and OTLP-proto survive any
term. `to_string/1` is `String.Chars`, strictly narrower:

| tag value | `Naming.to_str/1` (prom, proto) | `to_string/1` (json, avro) |
|---|---|---|
| `{:a, :b}`, `%{}`, a pid, a ref | `"{:a, :b}"` … | **raises `Protocol.UndefinedError`** |
| `[:a, :b]` | `"a,b"` | **raises `ArgumentError`** |
| `[104, 105]` | `"104,105"` | `"hi"` — silently different |

**Failure mode**: the raise lands inside `Push.export/1` (`sink/push.ex:157-174`), which has no
`rescue` and no `catch`. The GenServer dies, which costs more than the one export:

1. `state.prev` is lost. Under `temporality: :delta`, `prev == %{}` on restart means the next
   export emits each series' **entire cumulative value as one delta** — a counter at 10M reports
   a 10M spike. The crash path produces exactly the corruption the checkpoint rule protects
   against.
2. The offending tag value is still there next tick, so this repeats every `export_interval`.
   `Caliper.Reporter` supervises `:rest_for_one` (`lib/caliper/reporter.ex:48`), so once
   `max_restarts` is exceeded the reporter goes and the application supervisor above it follows
   — the "a sink must NEVER take the application down" rule, broken by a tag value.

**Reachability** is not speculative: nothing validates a tag value's type at record time
precisely *because* `Naming.to_str/1` is total, and a user `fun:` extractor returning
`{:ok, "x"}`, or a `%Plug.Conn{}` field that is a tuple, is an ordinary mistake. The in-tree
integrations are all careful, so this needs a user extractor or a raw `Caliper.inc/3` tag.

**Fix**: one word in three places — `Naming.to_str/1` instead of `to_string/1`, including
`Avro.Encode.string/1`'s fallback (`encode.ex:171`) and the `snapshot.resource` values
(`encode.ex:31`, `json.ex:57`). It also removes the charlist divergence above, a second quieter
correctness bug: the same metric renders `hi` in Avro and `104,105` in Prometheus.

---

## Warnings

### Export / sink correctness — ElixirReview

**W1 — WARNING — delta histograms report lifetime `min`/`max`, not the window's**
*(elixir #3)* — `lib/caliper/point.ex:202-215`
`subtract/2` recomputes `count`, `sum`, `zero_count`, `negative_count`, `underflow`, `overflow`
and `buckets`, and passes `min`/`max` through from `current` untouched. Under
`temporality: :delta` that contradicts the OTLP data model, where a delta point's `min`/`max`
describe *that point's* window. A process that saw one 30 s request at startup reports
`max: 30_000` on every delta window for the rest of its life, so a "worst latency this minute"
panel is pinned to an event from hours ago and never recovers. `min`/`max` genuinely cannot be
derived by subtraction, so this is a choice, not an oversight — but all three options beat
emitting the wrong semantics silently: omit under `:delta` (two lines in `subtract/2`; both new
encoders already handle `nil` — `json.ex:143-150`, `avro/encode.ex:178-179`); approximate from
the delta buckets (first/last non-zero bound); or document the deviation next to the temporality
note. Cumulative is unaffected.

**W2 — WARNING — `Caliper.Sink.PubSub.Transport.send/2` has no `:exit` guard, unlike Kafka's**
*(elixir #5)* — `lib/caliper/sink/pubsub.ex:131-145` vs `lib/caliper/sink/kafka.ex:172-183`
Kafka's transport catches `:exit` explicitly ("a producer that is restarting exits the caller
rather than returning"); Pub/Sub makes a structurally similar call with no guard. Verified
against the vendored dep: `GrpcConnectionPool.with_channel/2` is exit-free (zero GenServer calls,
reads ETS directly, has a `rescue` — `deps/grpc_connection_pool/lib/grpc_connection_pool/pool.ex:19,177-188`),
so the pool-not-started case really does return `{:error, _}` as `.dialyzer_ignore.exs` assumes.
**But** `PubsubGrpc.Client.run/2` (`deps/pubsub_grpc/lib/pubsub_grpc/client.ex:96-104`) converts
an exit to `{:error, %Error{code: :unavailable}}` **only** when the call message matches one of
the Gun `ConnectionProcess` shapes (`client.ex:106-130`), and otherwise does
`:erlang.raise(:exit, exit_reason, __STACKTRACE__)` — deliberately, per its own comment.
`grpc_connection_pool` supports both Gun and Mint adapters (`worker.ex:4,326-328`) and
`connection_process_call?/1` covers Gun's message set only. So on a Mint-adapter pool, a
connection-process exit mid-publish is re-raised and reaches `send/2` unguarded, with B2's crash
consequences (lost `prev` → delta spike; repeated crash → `rest_for_one` cascade). Exposure is
narrower than Kafka's, the mitigation is the same three lines, and the asymmetry between two
sibling transports is the defect regardless of adapter.

**W3 — WARNING — a transport that dies after a successful `init/1` is never re-initialised**
*(elixir #6)* — `lib/caliper/sink/push.ex:96-105,148-155`
`connect/1` has one clause, `%{transport_state: nil}`, and the only thing that produces a `nil`
`transport_state` is `init/1`. Nothing sets it back to `nil`. The lazy-retry path therefore
covers exactly one scenario — "the backend was down at boot" — and not "the backend was up at
boot and what `init/1` acquired has since gone". Concretely for Kafka: `ensure_client/2`
(`sink/kafka.ex:216-230`) starts a `brod` client under `brod_sup` and records
`owns_client?: true`. If that client terminates (its supervisor exceeding restart intensity, or
`:brod.stop_client/1`), the client id is unregistered, `produce_sync/5` returns
`{:error, :client_down}` (or exits, caught) forever, and `ensure_client/2` is never called
again. The sink reports one fault every five minutes and never recovers without an application
restart — the opposite of what the `init/1` comment promises. Re-running `init/1` after N
consecutive identical faults closes it; the counter already exists in `state.fault`
(`push.ex:296-314`).

**W4 — WARNING — `envelope_allowance/0` is an unmeasured 4096-byte constant**
🔺 **HIGH CONFIDENCE — also flagged by TestingReview (see W11)**
*(elixir #4)* — `lib/caliper/sink/push.ex:273`, used at `push.ex:243`
`chunk/2` sizes payloads as `max_bytes - 4096` and never measures the real envelope. For
OTLP/JSON that envelope is `Json.request/3` (`otlp/json.ex:54-65`), where each resource
attribute renders as `{"key":"…","value":{"stringValue":"…"}}` — 44 bytes of punctuation plus key
and value. Resource attributes are user-supplied; a deployment carrying k8s pod labels, a long
`service.instance.id`, a git SHA and a few `deployment.*` keys reaches 4 KB at roughly 40
attributes, and nothing warns. Past that point the payload exceeds the broker limit and **every**
export fails forever — a permanent failure wearing a transient failure's clothes (Kafka
`message_too_large`, Pub/Sub `INVALID_ARGUMENT`), collapsed by `report/2` into one log line every
five minutes. Cheap to make exact: `envelope/3` is already built per chunk and re-encodes the
resource every time, so measuring `IO.iodata_length(envelope([], resource, state))` once per
export and passing it into `chunk/2` costs one extra encode of an empty request and deletes the
guess. The comment at `push.ex:270-272` ("the OTLP/JSON envelope is the largest of the three and
still well inside this") holds for the scope name and version, which are fixed, but not for the
resource, which is not.

**W5 — WARNING — `terminate/2` runs a full network export with no shutdown budget**
*(elixir #7)* — `lib/caliper/sink/push.ex:130-140`, `child_spec/1` at `push.ex:29-35`
`child_spec/1` sets only `:id` and `:start`, so `:shutdown` defaults to 5000 ms for a worker.
`terminate/2` then runs a complete `export/1`: snapshot, encode, and one *blocking send per
chunk*, each with the transport's own timeout (OTLP `:timeout` defaults to 10_000 —
`sink/otlp.ex:101-115`; `brod.produce_sync/5` is called with no bound; Pub/Sub's is whatever the
caller passed). A multi-chunk export against a slow backend therefore reliably overruns 5 s: the
supervisor brutal-kills the process mid-send, the final flush is lost anyway, and every deploy
has paid five extra seconds in `Application.stop/1`. Two separable fixes: declare `shutdown:` in
`child_spec/1` so the budget is explicit and exceeds one send timeout; and bound the shutdown
export (a single chunk, or a deadline) — under `:delta` the shutdown export cannot commit
anything anyway, since `commit/3`'s result is discarded one line later. Shutdown *ordering* is
fine: sinks are appended last in the reporter's child list (`reporter.ex:46`), so reverse-order
shutdown stops them while the store they read is still alive — worth a comment near
`sink_children/2`, because `terminate/2` silently depends on it.
*Related*: TestingReview W19 — no test asserts the shutdown export happens at all.

**W6 — WARNING — `PubsubGrpc.status/1` reports an unclassifiable result as `:ok`**
*(elixir #8)* — `lib/caliper/integrations/pubsub_grpc.ex:285-288`

```elixir
def status(%{result: :ok}), do: :ok
def status(%{result: {:error, _}}), do: :error
def status(_metadata), do: :ok   # classify/1 returns bare :unknown for an unrecognised shape
```

The fallback catches precisely the case the comment names — `result: :unknown`, the shape the
library *could not classify* — and books it as a success. `error_code/1` is consistent about this
(`:none`), so an unclassifiable call is indistinguishable from a healthy one in both tags, and an
upstream change in return shape would surface as a flat 100% success rate rather than as a
visible gap. `:unknown` is already in `@error_codes`; `status`'s domain is `[:ok, :error]`, so
`:error` is the honest mapping. `Caliper.Integrations.GRPC.status/1` (`integrations/grpc.ex:362`)
gets this right — unrecognised folds to `"unknown"`, not to a success.

### Test suite — TestingReview

*(No Iron Law violations. `async: false` is correct and required on all three new files;
`grafana_test.exs` correctly `async: true`. No Mox, no factories, no `Process.sleep`, no mocking
of internal modules — `Recorder`/`Flaky` are hand-written stubs at the declared
`@behaviour Caliper.Sink.Transport` boundary, which is exactly right. No remaining instance of
the already-fixed bug shape — a filter missing the `caliper_` prefix asserting over an empty
list — survives; every `Enum.filter`/`Enum.any?`/`for` in the four files was checked.)*

**W7 — WARNING — the chunk-packing branch has zero coverage, in both tests that exist to cover it**
🔺 **HIGH CONFIDENCE — same root as ElixirReview W4 and elixir suggestion #10**
`test/sink_push_test.exs:123-139`
`Push.chunk/2` computes `budget = max(max_bytes - envelope_allowance(), 1)` with
`envelope_allowance/0 == 4_096` (`lib/caliper/sink/push.ex:234`, `:264`). The first test passes
`100` → budget `1`; the second passes `4_200` → budget `104` against metrics of 50/10_000/50
bytes. In *both*, `size + metric_size > budget` is true for every metric after the first, so
every metric lands in its own chunk and the accumulating clause (`push.ex:252-253`,
`true -> {chunks, [metric | current], size + …}`) is never taken. A regression that started a new
chunk unconditionally — i.e. chunking that never packs, the degenerate "one request per metric"
the chunking exists to avoid — passes the whole suite. *Fix*: add a case above the allowance,
e.g. ten 10-byte metrics with `Push.chunk(metrics, 4_096 + 25)`, and assert the grouping
(`assert length(chunks) == 4`), not just `Enum.concat/1`. ElixirReview adds a boundary case:
`max_bytes: 4096 + 300` with three 100-byte metrics expecting `[[a, b, c]]`, plus one where
`size + metric_size == budget` must still pack.

**W8 — WARNING — the split test never checks that a part is actually under the limit**
`test/sink_push_test.exs:103-121`
It asserts `length(payloads) > 1` and that each part decodes, but nothing asserts
`byte_size(payload) <= 4_100`. The stated invariant is "stays under the broker's message limit";
dropping or mis-signing `envelope_allowance()` would emit oversized requests that Kafka rejects
at runtime while this test stays green. *Fix*:
`for payload <- payloads, do: assert byte_size(payload) <= 4_100`.

**W9 — WARNING — "…and retries" is not asserted; the only non-trivial assertion is tautological**
`test/sink_push_test.exs:196-241`
`Push.flush/2` is `GenServer.call(:flush)` and `handle_call(:flush, …)` replies `:ok`
unconditionally, success or failure (`push.ex:122-125`). So `assert :ok = Push.flush(Reporter,
Flaky)` (line 239) cannot fail. `Flaky.send/2` (line 213) is `do: :ok` and records nothing, so no
assertion observes a payload ever reaching the transport after `Flaky.allow()`. The test
therefore proves only `Process.alive?/1`. A regression in `export/1`'s disconnected clause
(`push.ex:144-151`) that stopped re-calling `connect/1` — the actual lazy-retry mechanism —
would pass. *Fix*: give `Flaky` the same recording Agent as `Recorder`; assert
`Flaky.sent() == []` before `allow()` and `!= []` after. (The same `:ok = flush()` at lines
150/158/171/184/186 is only noise — there the real assertion is `Recorder.sent()`.)

**W10 — WARNING — the delta test asserts nothing if the second encode is empty, and never asserts the exemption it documents**
`test/encoding_test.exs:132-146`
The body is `for metric <- decode_metrics(metrics), do: assert Map.has_key?(metric, "gauge")`.
If `Json.encode/2` returned `[]` for the second window the loop body never runs and the test
passes. It is non-vacuous *today* only because the fixture's `poll every: 50` block
(`test/support/fixtures.ex:33-39`) guarantees gauges in the snapshot — an incidental property of
the fixture, not of the test. The stated rule ("gauges are exempt: a gauge is a reading, so it is
reported every time") is consequently unverified: an encoder that suppressed *everything* under
`:delta`, gauges included, is green. *Fix*: `decoded = decode_metrics(metrics)`, then
`assert Enum.any?(decoded, & &1["gauge"])` alongside the existing loop.

**W11 — WARNING — the Avro reader is independent of the encoder but not of the schema, so the schema↔encoder contract is untested**
`test/encoding_test.exs:154-170` + `:265-288`
`read_record/1` hardcodes the field order (name, description, unit, kind, temporality, monotonic,
start, time, resource, attributes, value) and `read_value/2` hardcodes union branch indices
1=long, 2=double, 3=Histogram, 4=ExponentialHistogram. The schema test next to it checks only
*membership* — `"null" in branches`, `"long" in branches`, `"double" in branches` (lines
163-165), `"Histogram" in records` (168) — and never inspects `"symbols"` for the
`Kind`/`Temporality` enums. `Caliper.Avro.Schema` itself warns that "reordering these silently
reinterprets every value ever written" (`lib/caliper/avro/schema.ex:120-126`), yet reordering the
union in `@schema` without touching `@long`/`@double`, or reordering `Kind`'s `symbols`, changes
what every real Avro consumer decodes while leaving both tests passing: the schema test is
order-agnostic and the encode test agrees with the *encoder*. Same for the record's field order.
This is the one place where the two readers encode the same assumption twice. *Fix*: derive the
reader from `Avro.Schema.schema()`, or at minimum assert positions —
`Enum.at(branches, 1) == "long"`, `Enum.at(branches, 2) == "double"`,
`Enum.at(kind["symbols"], 2) == "HISTOGRAM"`, and that the field-name list equals the order
`read_record/1` assumes.

**W12 — WARNING — Avro is never encoded under `:delta`, and `temporality`/`monotonic` are read and discarded**
`test/encoding_test.exs:172-207`
Every Avro test calls `Avro.Encode.encode(snapshot(), state())` with the cumulative default
(`state/0`, lines 43-50). `read_record/1` throws away `temporality` (line 270) and `monotonic`
(line 271). A counter row stamped `DELTA` under a cumulative sink, or `monotonic: false`, is
invisible — and for a warehouse consumer that is exactly the "wrong numbers, no error" failure
the moduledoc says these tests exist to catch. One `state(temporality: :delta)` test asserting
the enum index and the delta value would close it.

**W13 — WARNING — "absent on success and present on failure" would pass if the attribution were swapped**
`test/integrations_transport_test.exs:124-145`
Two events are emitted (`method="ok"` and `method="bad"`) and the assertions are two bare
substring checks against the whole scrape (`out =~ failure_stage="none"`,
`out =~ failure_stage="local_pre_send"`). Neither is tied to a series, so an integration that
attached `local_pre_send` to the success and `none` to the failure — the precise inversion the
test is named after — passes. *Fix*: use `value/1` with the full prefix, e.g.
`value(~s(grpc_rpcs_total{service="s",method="ok",…failure_stage="none"))`.

**W14 — WARNING — same shape for status mapping**
`test/integrations_transport_test.exs:73-88`
Statuses 5 and 14 are emitted in one loop and the test asserts only that `status="not_found"` and
`status="unavailable"` both appear somewhere. A mapping that returned `unavailable` for 5 and
`not_found` for 14 is green. Emit one event per assertion, or assert the full series. (`:92` and
`:107` use the same substring style but emit a single event, so there they are tied to the right
event and are fine.)

**W15 — WARNING — Missing: a transport that fails *mid-batch***
`send_all/3` halts on the first failing chunk and `export/1` then retains the checkpoint for the
whole snapshot (`push.ex:177-192`) — the documented all-or-nothing trade-off that makes `:delta`
double-count on partial failure and is the stated reason both broker sinks default to
`:cumulative`. `Recorder` can only fail everything (its `fail` flag, lines 31/38-43), so no test
covers: chunk 1 accepted, chunk 2 rejected → checkpoint retained, chunk 1's payload already on
the wire. That behaviour is load-bearing for the documented default and currently rests on
reading the code. *Fix*: make `Recorder.fail/1` take a count or an `after: n` so it accepts `n`
payloads then fails, then assert `length(Recorder.sent()) == 1` and that the next successful
export repeats the first chunk's points.

**W16 — WARNING — Missing: `terminate/2` flush and `close/1`**
`test/sink_push_test.exs:47-49` explains that the recorder is supervised *precisely* so the
shutdown export does not crash — but no test asserts the shutdown export happens. Assertions all
run before the sink terminates, so if `terminate/2` (`push.ex:128-138`) stopped exporting, every
test still passes and the last window is silently dropped on every deploy. The optional `close/1`
callback is likewise never exercised: neither `Recorder` nor `Flaky` defines it, so only the
`function_exported?/3`-false path runs. *Fix*: in one test, `emit(2)` then
`stop_supervised!(…)` the sink and assert the extra payload arrived; give `Recorder` a `close/1`
that records. *Related*: ElixirReview W5 (no shutdown budget on that same export).

### Security — SecurityReview

*(0 blockers. Credential handling in the new sinks is deliberate and mostly right: OTLP headers
never reach a log line or a fault signature, `brod`'s `:client_config` is never inspected on the
hot path, `PubsubGrpc.Error.details` is genuinely never read. No SQL, no deserialization, no
`String.to_atom` on external input, no `raw/1`, no hardcoded secrets anywhere in the diff.)*

**W17 — WARNING — OTLP endpoint URL is logged verbatim, leaking in-URL credentials**
`lib/caliper/sink/otlp.ex:114`, `:146`, `:150` → `lib/caliper/sink/push.ex:308`, `:321`, `:335`

```elixir
def target(%{url: url}), do: url                       # otlp.ex:114
"HTTP #{status} from #{state.url}: …"                  # otlp.ex:146
"#{state.url} unreachable: #{inspect(reason)}"         # otlp.ex:150
```

`Push.report/2` writes that string with `Logger.warning` on the first failure (`push.ex:335`),
again every 5 minutes while it persists (`push.ex:321`), and puts `target(state)` into the
recovery line (`push.ex:308`). The URL comes from `:endpoint`,
`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` (`otlp.ex:193-206`) with
no sanitisation, and those sources routinely carry credentials in the URL itself:
**userinfo** — `https://123456:glc_eyJvIjoi…@otlp-gateway-prod-us-east-0.grafana.net/otlp/v1/metrics`
is the shape several OTLP SaaS vendors document, and `:httpc` accepts it (`otlp.ex:121`
charlist-ifies the URL and passes it straight through); and **query string** —
`…/v1/metrics?api-key=…` for vendors that take a key that way.
**Failure mode**: a collector down for an hour writes the bearer/basic credential into the
application log ~12 times, plus once more on recovery. Logs are typically shipped to a system
with wider read access than config or env — and `OTEL_EXPORTER_OTLP_HEADERS`
(`otlp.ex:208-226`), the channel the code *does* protect, is bypassed entirely by this path.
Highest-value fix in the review and local: a `redact/1` that nils `userinfo` and `query`, with
both forms stored in the transport state (`url` for the request at `otlp.ex:121`, the redacted
one for `target/1` and the two messages) so redaction is paid once at init rather than per
failure. OWASP A09:2021 / CWE-532. The leak exists only because the URL is simultaneously the
identity of the target (which the fault message must name) and a potential secret carrier.

**W18 — WARNING — docker stack publishes every port on all host interfaces**
🔺 **HIGH CONFIDENCE — also flagged by DeployReview, as SUGGESTION `S5`** *(severity differs; see
Summary)*
`docker/docker-compose.yml:16`, `:50`, `:128`, `:161-164`, `:189`
Every mapping is the bare `"PORT:PORT"` form, which Docker publishes on `0.0.0.0`, not
`127.0.0.1`. Combined with the service configuration in the same file, on any shared network
(office, conference, café, a cloud VM with a public IP) this hands every peer:
* `:189` + `:191-194` — Grafana with `GF_SECURITY_ADMIN_PASSWORD: admin`,
  `GF_AUTH_ANONYMOUS_ENABLED: "true"`, `GF_AUTH_ANONYMOUS_ORG_ROLE: Admin`, i.e.
  unauthenticated admin: datasource creation, and — because the provisioned datasource uses
  `access: proxy` (`docker/grafana/provisioning/datasources/datasources.yml:7`) — a request proxy
  into the docker network.
* `:16` + `:11-14` — Prometheus with `--web.enable-lifecycle` (anyone can `POST /-/reload`),
  `--web.enable-remote-write-receiver` and `--web.enable-otlp-receiver`. Both receivers are
  unauthenticated writes: a LAN peer can forge or drown the very series this project exists to
  produce, or fill the `prometheus-data` volume.
* `:128` — the Pub/Sub emulator, which also binds `0.0.0.0:8085` *inside* the container (`:125`),
  so a peer can publish messages the collector will ingest into the same pipeline as Caliper's
  own exports.
* `:161-164` — the collector's OTLP ingress and its `8889` exposition.
DeployReview's `S5` adds that `:50` publishes `29092` — a PLAINTEXT broker with no ACLs, i.e.
write-capable, a larger surface than a read-only Prometheus — and confirms the fix costs nothing:
the demo dials `{"localhost", 29_092}` and the collector reaches both over the compose network,
not via the published port. Fix is mechanical: `"127.0.0.1:9090:9090"` and so on for all five
services. The in-container `0.0.0.0` binds (`collector.yaml:5`, `:7`, `:64`, compose `:125`) are
correct and should stay — they are what makes the service reachable from a sibling container.

### Deployment / CI — DeployReview

*(Docker **was** available; every claim marked verified was executed against the pinned images.
Production checklist N/A — Caliper is a library: no `runtime.exs`, no Dockerfile, no release, no
k8s manifests. Iron Law 5 (no CPU limits) satisfied — no `cpus`/`cpu_quota`/`deploy.resources`
anywhere.)*

**W19 — WARNING — the `integration` CI job now transitively boots Kafka and a ~1 GB emulator**
`.github/workflows/ci.yml:384`; `docker/docker-compose.yml:174-183`
The step is still `docker compose -f docker/docker-compose.yml up -d prometheus otel-collector`,
and the comment above it (`ci.yml:381-382`) still says the only container trimmed is Grafana.
That is now wrong: `otel-collector` gained `depends_on: kafka-init: service_completed_successfully`
and `pubsub-init: service_completed_successfully`, and `docker compose up` starts dependencies
unless `--no-deps` is given. The job therefore also pulls and starts `kafka`, `kafka-init`,
`pubsub-emulator` and `pubsub-init` — including
`gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.2-emulators`, which `docker images`
reports locally at **1.0 GB**, plus a 411 MB JVM broker.
**Failure mode**: the `:integration` tests are, per `ci.yml:348-353`, the only proof that the
hand-written OTLP protobuf encoder emits bytes a real collector accepts and that exponential
histograms survive as Prometheus native histograms. Those assertions now go red when Kafka or the
Pub/Sub emulator is unavailable for reasons unrelated to OTLP — a registry stall on a 1 GB image,
a runner short on disk, a broker that misses its health window. The dependency fan-out went from
1 service to 5, and removing `protobuf` from `mix.exs:101` means this job is now the *only*
independent check on the encoder. Making it flakier and making it load-bearing happened in the
same commit. (Not a timeout issue: `up -d` blocks until `depends_on` settles, so the 60×1 s wait
loop at `ci.yml:388-394` is not what expires; the time is paid in the un-timed `up -d` step.)
*Fix*: `up -d --no-deps prometheus otel-collector` with a collector config that drops the two
broker receivers, or move the broker receivers into a second collector service so the OTLP
assertions keep a single dependency.

**W20 — WARNING — `prometheus.yml` tells the reader to use resource attributes to separate the transports; nothing produces distinguishing attributes** *(verified false)*
`docker/prometheus/prometheus.yml:16-19`; `lib/caliper/reporter.ex:155-165`;
`lib/caliper/sink/push.ex:72`; `docker/otel/collector.yaml:51-52, 74-78`
The new comment says *"…use the OTLP resource attributes to tell the transports apart."* The
resource map is built **once per reporter** by `Caliper.Reporter.resource/2` and handed to every
sink inside the snapshot (`Snapshot.resource`); `Caliper.Sink.Push` exposes no `:resource` option
and its scope is the constant `{"caliper", vsn}` (`push.ex:72`). All three push sinks therefore
emit **byte-identical** resource attributes and scope. There is no attribute to tell them apart
by. **Verified** by running the library against the live stack with the OTLP sink *and* the Kafka
sink attached to one reporter, flushing both, then reading `:8889`: one series, not two
(`caliper_demo_requests_total{job="caliper",…} 1`). The Kafka path did deliver — consumer group
`caliper-otel-collector` at `CURRENT-OFFSET 26 / LAG 0` — but its contribution is
indistinguishable from the HTTP one at the exposition endpoint.
**Failure mode**: numbers are *not* corrupted (every sink reads the same cumulative storage, so
colliding series carry the same value). The loss is observability of the transports themselves:
**if the Kafka or Pub/Sub sink silently stops exporting, the series stays fully populated by the
OTLP sink and the dashboard looks perfect.** That is precisely the property this stack was
extended to demonstrate, and the one thing it cannot show. A reader who follows the comment's
advice will look for an attribute that is not there. *Fix*: add a per-sink resource/attribute
override so each transport stamps itself (then one scrape target genuinely suffices), or give
each transport its own collector pipeline + exposition port and a scrape job each — and correct
the comment. If neither is wanted, the comment should say outright that the transports are *not*
distinguishable downstream, which is exactly what `collector.yaml:75-78` already says ("a metric
is indistinguishable downstream") — the two files currently contradict each other.

**W21 — WARNING — No `restart:` policy anywhere, and the new Kafka receiver hard-fails at startup** *(verified)*
`docker/docker-compose.yml` (no `restart:` on `prometheus`, `kafka`, `pubsub-emulator`,
`otel-collector`, `grafana`); new `kafka` receiver at `docker/otel/collector.yaml:16-23`
**Verified**: with the broker unreachable the collector does not degrade — it exits:
`Failed to start component {"error": "kafka: client has run out of available brokers to talk to:
dial tcp: lookup kafka … no such host", "type": "Receiver", "id": "kafka"}` →
`Error: cannot start pipelines`. The container's log history shows the same outcome from the
exporter side on a previous run (`dial tcp: lookup prometheus … no such host` →
`failed to shutdown pipelines: EOF`), and the container stayed exited.
**Failure mode**: `docker compose restart kafka`, a broker OOM, or stopping Prometheus for a
moment leaves `otel-collector` **permanently dead** with no automatic recovery, while
`docker compose ps` shows every other service healthy and Prometheus keeps scraping a target that
is simply gone. Before this change the collector's only start-time dependency was its own
listeners, so the missing restart policy was nearly unobservable; the Kafka receiver is the first
component in this stack that fails hard at `Start`, converting a latent omission into a routine
one. *Fix*: `restart: unless-stopped` on `otel-collector` (and arguably `kafka`, `prometheus`,
`pubsub-emulator`). It must **not** be added to `kafka-init`/`pubsub-init` — with any restart
policy the `service_completed_successfully` condition could never settle.

---

## Suggestions (grouped)

**Chunking totality & the 4096 constant** *(elixir #9, #10 — same root as W4/W7)*
`chunk([], n)` yields one empty chunk (`push.ex:242-266`): the reduce returns `{[], [], 0}` and
the tail gives `[[]]` — one chunk with no metrics, i.e. one empty OTLP request (or, for `:ocf`, a
container with a zero-object block). Unreachable today via `export/1`'s `[] ->` clause, but
`chunk/2` is `@doc false`-public and test-called; `def chunk([], _), do: []` makes it total.

**Hot-path allocation** *(elixir #11)*
`Schema.json/0` (`avro/schema.ex:147`, called from `avro/encode.ex:133`) re-encodes a
compile-time constant (~1.5 KB nested map) once per chunk per export, forever. `@json
JSON.encode!(@schema)` at compile time (or `:persistent_term`) removes it; the surrounding
`long(…)`/`string(…)` header prefix is invariant too and could be one precomputed iolist.
Allocation on a path whose whole justification is avoiding re-encoding (`push.ex:230-232`).

**OTP hygiene in `Push`/transports** *(elixir #12, #13, #14)*
- `init/1` traps exits (`push.ex:54`) with no `{:EXIT, _, _}` `handle_info` clause — latent today
  (neither transport links), but an explicit clause documents that, and is the natural home for
  clearing `transport_state` per W3.
- Three near-identical `class/1` "reduce a reason to a stable signature" helpers
  (`push.ex:108-111`, `kafka.ex:202-203`, `otlp.ex:177-183`); `Transport`'s typedoc already
  states the contract (`sink/transport.ex:20-29`), so a `Transport.signature/1` would put the
  rule next to its specification.
- `ensure_httpc/0` (`otlp.ex:184-191`) is a two-clause `case` over an open return: any other
  `{:error, reason}` raises `CaseClauseError` out of `Transport.init/1`, which `Push.connect/1`
  does not rescue, so the sink fails to start and takes the reporter's supervisor with it at boot
  — the outcome lazy-connect exists to avoid, when the callback already has an `{:error, term()}`
  channel. (Also: `:httpc` has no `close/1`, so the profile outlives the sink — harmless, but
  asymmetric with Kafka's `owns_client?` teardown.)

**Release hygiene** *(elixir #15)*
`mix.exs:4` still `@version "0.4.0"` while the diff adds three sinks, two encoders and three
integrations. Presumably deliberate pre-release sequencing; noted for publish time.

**Test assertions that are weaker than their names** *(testing)*
- `sink_push_test.exs:95-101` — "an export that fits is one payload" asserts only
  `length(…) == 1`; an empty request passes. `assert point_count(hd(Recorder.sent())) > 0`.
- `encoding_test.exs:72-73` — `assert "caliper_signups" in names or Enum.any?(names,
  &String.contains?(&1, "signups"))`: the `or` makes the exact-name check unenforceable. Pick one.
- `grafana_test.exs:331-347` — solid, and the `ci.yml:235-252` claim is accurate; but
  `assert decoded["panels"] != []` also passes for `nil`, and requiring a heatmap in *every*
  dashboard makes a future histogram-free dashboard a test failure rather than a choice.
- `encoding_test.exs:43-50` — `state/0` hand-builds the sink state map instead of deriving it
  from `Push.init/1`; a drifting default (e.g. `histograms` flips to `:explicit`) leaves these
  tests asserting old behaviour. Assert once that the two agree.

**Tests that pin incidental ordering** *(testing)*
- `integrations_transport_test.exs:216-224` pins element order of `client_connections/1`
  (`:connected` before `:dead`); compare sorted lists or `MapSet`s.
- `:38-47` — `lines/1`/`value/1` prefix matching pins label order; defensible as a wire contract,
  but a label-order change fails ~15 tests with "expected 1, got nil", reading as a counting bug.
  A one-line comment saying the order is deliberate would save a debugging session.

**Misleading names/comments in test helpers** *(testing)*
- `sink_push_test.exs:80-92` — `point_count/1` counts **metrics**, not data points (the final
  `Enum.count(fn {tag, _} -> tag == 2 end)` runs over `ScopeMetrics` where tag 2 is `metrics`;
  `NumberDataPoint` is one level deeper). Harmless at `> 0`, but the name and comment are wrong.
- `:285-287` — the comment says Gauge (field 5) is walked; the code only descends field 7 (Sum).
  The code is right: descending field 5 would add the fixture's poller gauges (`uptime` 42, two
  `queue_depth` 7s) to every window and break the `== 8`/`== 5`/`== 3` assertions. Worth saying
  so — that exclusion is *why* those numbers are stable.
- `sink_push_test.exs:197` — `defmodule Flaky` inside a test body leaks a global module and warns
  on redefinition under reload or `--repeat-until-failure`. Move it beside `Recorder`.
- `integrations_transport_test.exs:299-303` — the *correct* form of the already-fixed bug
  (`lines/1` supplies the `caliper_` prefix, result asserted non-empty with a message). No change
  needed; the pattern the others should follow.
- `async: false` on all three new files is correct and necessary — `Caliper.Test.Fixtures.Reporter`
  registers under its module name and attaches `:telemetry` handlers keyed by reporter; both
  `encoding_test.exs:22` and `sink_push_test.exs:46` `start_supervised!(Reporter)`;
  `sink_push_test` also registers `Recorder`/`Flaky` Agents and the `Reporter.Recorder` GenServer
  under global atoms; `integrations_transport_test` attaches handlers for globally-named events.
  Worth a one-line comment saying why.

**Cheap uncovered paths** *(testing)*
`export/1`'s `metrics == []` branch, which still commits the checkpoint (`push.ex:170-171`); and
the whole fault-collapsing block (`push.ex:275-310`) — one warning per run of identical failures,
a 5-minute heartbeat, a recovery line carrying the miss count (~40 lines, a monotonic clock and a
signature comparison). The "failing transport" test (`sink_push_test.exs:181`) already walks
fail → recover without a single `capture_log` assertion.

**Dev-stack hardening and labelling** *(security ×2, deploy S5 — see W18 for the port finding)*
- `docker-compose.yml:191-194`, `otel/collector.yaml:36`, `:58-60` — `GF_SECURITY_ADMIN_PASSWORD:
  admin` plus anonymous-Admin, and the collector's `insecure: true` / `tls: insecure: true`, are
  correct here and wrong everywhere else — and are exactly the lines copied into a staging compose
  file. The Kafka and Pub/Sub sections carry long justifying comments; these carry none. A
  `# dev only — never outside localhost` on each would make the copy-paste visibly wrong.
- `docker/pubsub/init.sh:29-30` — `${PROJECT}`/`${TOPIC}` interpolate into a JSON string literal
  unescaped, so a value containing `"` or `\` yields malformed JSON and a confusing 400 instead of
  a clear error. Robustness, not a boundary: both default to constants. *No shell-injection issue
  otherwise* — `set -eu`, every expansion quoted, no `eval`, no unquoted glob, no word-splitting,
  and a `curl` failure propagates through `code=$(…)` under `set -e`.

**Cardinality documentation** *(security)*
`lib/caliper/integrations/brod.ex:97` — `tag(:topic)` carries no `values:` domain, so the only
bound is `max_series: 500` (`brod.ex:80`). The moduledoc's "`topic` is bounded by the
application" holds for static-topic deployments but not for per-tenant topic naming, where series
count tracks tenant count and `:max_series` is the real bound rather than a backstop. Worth one
clause, in the spirit of the `partition` explanation below it. *Not a DoS finding*: over-cap
writes fold into one overflow series (`lib/caliper/store.ex:131`, `:140-148`).

**Hardening note (recorded, not a finding)** *(security)*
`kafka.ex:228` logs `inspect(reason)` from `:brod.start_client/3`; that reason can structurally
contain the client config (`brod_supervisor3:handle_start_child/2` returns `{error, {What,
Child}}` whose `mfargs` carries `Config`). Non-finding because `brod_utils:init_sasl_opt/1`
replaces the SASL password with a closure explicitly "to avoid the plain text being dumped to
crash logs" (`deps/brod/src/brod_utils.erl:406-414`), and `brod_client:init/1` defers all
connection work to `handle_continue/2` so `start_link` does not fail for an unreachable broker.
Not covered by the closure trick, should that branch ever be reached: the SASL **username**,
`ssl: [password: …]`, and `sasl: {callback, Mod, Args}`. Logging `class(reason)` instead is cheap
and consistent with the rest of the module.

**Compose/CI drift and pinning** *(deploy S1–S4, S6–S8)*
- `S1` — `docker-compose.yml:177-179` claims both broker receivers fail at startup; *verified
  false for Pub/Sub*: with no emulator at all the collector started cleanly and ran the full 39 s
  probe. Only Kafka aborts. The configuration is still right (waiting for `pubsub-init` avoids a
  receiver silently pulling a non-existent subscription forever), but the stated reason is half
  wrong and a future reader may conclude the Pub/Sub path is self-announcing when it is not.
- `S2` — `init.sh:26` accepts `200|409` on the *subscription* PUT, conflating "already exists"
  with "already exists, bound to a different topic" (Pub/Sub returns `ALREADY_EXISTS` either
  way): the collector attaches to a subscription that will never receive Caliper's messages and
  every container is green with an empty dashboard. Unreachable against the in-memory emulator as
  configured; bites a long-lived emulator or a real project. A `GET` + `topic` comparison closes
  it.
- `S3` — topic/subscription/project names duplicated across four files with no check
  (`init.sh:14-16` vs `collector.yaml:33-34`; `docker-compose.yml:101` vs `collector.yaml:18` vs
  `examples/demo/lib/demo/application.ex`). All four currently agree. A rename in one place
  produces a stack that starts healthy and moves no data. `ci.yml:206-254` already guards this
  class of drift for dashboards; transport names have no equivalent.
- `S4` — images pinned by mutable tag (`docker-compose.yml:5, 47, 92, 117, 141, 157, 186`) while
  Actions are pinned to 40-hex SHAs (`ci.yml:27, 29, 35`) with the rationale "a moved tag cannot
  inject code here". The collector image runs inside the `integration` CI job, so the argument
  applies verbatim; `image: repo@sha256:…` would make the rigor uniform.
- `S6` — `ci.yml:343`'s "Resolved versions" grep was not extended with `brod`/`pubsub_grpc`,
  which are declared `>= 4.0.0` / `>= 0.9.0` (`mix.exs:76-77`) — open upper bounds, the exact
  reason that job exists, so the most interesting versions to print are the missing ones.
- `S7` — `Caliper.Sink.Kafka` silently requires a C/CMake toolchain (`mix.lock:8`: `brod` builds
  via `[:cmake, :rebar3]`, `crc32cer` is a NIF), the classic Alpine/musl release failure. CI's
  `ubuntu-latest` has cmake so nothing is red; `mix.exs:73-77` justifies the deps on the runtime
  axis only and `kafka.ex`'s moduledoc options list (`:83-90`) is silent. One sentence saves a
  consumer a confusing build failure.
- `S8` — `.dialyzer_ignore.exs:29` is a file+category filter (`{"lib/caliper/sink/pubsub.ex",
  :pattern_match_cov}`), masking *any* future `pattern_match_cov` in that file.
  `list_unused_filters: true` will flag the entry if upstream's spec is fixed, but not a second,
  genuine warning hiding behind it. A `{file, :category, line}` 3-tuple narrows it.

**Pre-existing, noted not analysed** *(testing)*
`test/grafana_test.exs:232-237` — `for variable <- dashboard["templating"]["list"], …` asserts
nothing if no `custom`/`query` variable survives the filter; unchanged in this diff.

---

## Verified Correct

**ElixirReview** — everything the brief flagged as suspect cleared, each after real reading:
Avro primitives (`avro/encode.ex:155-192`) — zigzag `2n`/`-2n-1`, little-endian 7-bit varint with
continuation bit, `zigzag/1` cannot go negative so `varint/1`'s base clause is safe, enum values
`int`-encoded, union branch indexes `long`-encoded (a bare varint would make branch 1 decode as
`-1`), array/map blocks `count, items…, 0` and self-delimiting (which is what makes datum
concatenation legal), OCF header `"Obj", 1, {meta, 0}, sync, count, size, body, sync` with `bytes`
not `string` for the schema. `double/1` on integers correct for every histogram value
(ArithmeticError needs an integer sum over ~1.8e308). Record field order matches
`avro/schema.ex:52-123` field-for-field including both histogram records, `@kinds`, `@temporalities`
and `union_index/1` match the enum/union symbol order, `counts` one longer than `bounds` as
documented. `Json.request/3` with an empty metric list renders `"metrics":[]` — valid JSON.
Protobuf-JSON mapping: every int64 a string, every double/int32 a number, lowerCamelCase
throughout, `put_bounds/2` omitting absent `min`/`max` rather than sending `0`. `chunk/2`'s
splitting logic: `current == []` reachable only on the first element, `size + metric_size >
budget` has the right strictness (a chunk exactly filling the budget still packs), oversized
metric goes out alone, `measure/1` is `IO.iodata_length/1` so all three encodings measure real
bytes. The `delta == 0 and Map.has_key?` guard (`point.ex:85`) — the `Map.has_key?` half is
load-bearing. `prev` is bounded by cardinality, not outage length; gauges never enter it; series
cannot vanish and reappear, so the rebuild cannot resurrect a stale checkpoint. Histogram scaling
has no double-scale bug (`le` bounds are pre-built in export units). No process-dictionary use
anywhere in `lib/`. Timer discipline: `schedule/1` runs in `init/1` and `handle_info(:export, _)`
only, so a flush cannot leave a second timer. Encoder dispatch exhaustive over the closed
`Metric.kind`. All integration tag extractors total (catch-all + guarded happy path; `GRPC.status/1`
avoids the raising `code_name/1` and matches `GRPC.Client.Stream` structurally — right for an
optional dep). `PubsubGrpc.status_of/1`'s rescue claim accurate. `.dialyzer_ignore.exs` entries
each justified against a named upstream contract.

**TestingReview** — no Iron Law violations. The delta-checkpoint pair
(`sink_push_test.exs:147`, `:166`) reads real numbers off the wire through an independent
protobuf reader; the integrations tests pin traps that would otherwise produce quietly wrong
counts; `async: false` is correct and required on the three new files and `grafana_test.exs` is
correctly `async: true`; the `Recorder`/`Flaky` stubs sit at a declared `@behaviour` boundary. No
surviving instance of the already-fixed empty-filter bug shape.

**SecurityReview** — OTLP headers never reach a log line or fault signature; `brod`'s
`:client_config` never inspected on the hot path; `PubsubGrpc.Error.details` genuinely never read
and additionally protected by `@derive {Inspect, only: [:code, :message, :grpc_status]}`; `brod`
produce errors cannot carry the payload (`brod_producer:produce_cb/4` delivers via `Pid ! {produce,
…}` + monitor, not `gen_server:call`); `target/1` strings for Kafka and Pub/Sub carry no secret;
`Push.report/2` adds nothing of its own. Every new tag bounded by an explicit `values:` domain or
by `:max_series`, with over-cap writes folding into one overflow series (`store.ex:131`,
`:140-148`, `:192`) — so no new label is a cardinality DoS vector; gRPC `target`, `request` and
`headers` are deliberately not labels. No SQL/`fragment` interpolation, no `String.to_atom` on
external input, no `raw/1`, no `binary_to_term`, no path traversal, no hardcoded secrets.
*Not run (no Bash access)*: `mix sobelow --exit medium`, `mix deps.audit`, `mix hex.audit`.

**DeployReview** *(executed against pinned images)* — V1 Kafka dual listeners verified end to end
from the host with the project's own `brod` (bootstrap on `HOST` returns `localhost:29092`,
leader reconnect resolves, `produce_sync` succeeds; `CONTROLLER` correctly absent from
`KAFKA_ADVERTISED_LISTENERS`). V2 both collector encoding names correct in `0.117.0` — with
negative controls, and noting `otelcol validate` exits 0 on `encoding: bogus_enc` so it proves
nothing. V3 cold start clean: kafka healthy in ≈11 s, both init containers exit 0, collector
starts last, `restarts=0`; `restart: "no"` on the init containers is *required*, not incidental.
V4 `group_id` + `initial_offset: earliest` resume correctly (`LAG 0` after restart; broker
restart discards the backlog regardless, as the comments say), and an injected malformed message
is logged and skipped without wedging the pipeline. V5 no port/volume/name collisions. V6 the
`GHSA-w4f7-4cxr-rv3c` ignore is justified and the comment *understates* it — the defect is in
cowlib, and this tree resolves cowlib 2.24.0 / cowboy 2.23.0 / gun 2.8.0, all past patched; two
caveats: the "newest gun on Hex is 2.9.0" clause is point-in-time and `--ignore-advisory-ids` is
permanent and unconditional, so a *downgrade* under the patched version stays green silently.
V7 `skip_code_autolink_to` is a three-entry exact-string allowlist that cannot hide a typo
elsewhere; `mix docs --warnings-as-errors` still fails on everything else.

---

## Coverage

| File | Represented | Blockers | Warnings | Suggestions |
|---|---|---|---|---|
| `elixir.md` | Yes | 2 | 6 (W1–W6) | 7 |
| `testing.md` | Yes | 0 | 10 (W7–W16) | 12 (+1 pre-existing) |
| `security.md` | Yes | 0 | 2 (W17–W18) | 3 |
| `deploy.md` | Yes | 0 | 3 (W19–W21) | 8 |

No coverage gaps.

## Pre-merge checklist

- [ ] **B1** — thread globals onto the snapshot / fix `Point.build/6`; add a `global_tags:`
      regression test covering `:otlp_json` and `:avro`.
- [ ] **B2** — `Naming.to_str/1` for all tag keys/values and resource values in
      `otlp/json.ex` and `avro/encode.ex` (incl. `Avro.Encode.string/1`'s fallback).
- [ ] **W4/W7** — measure the envelope once per export; add a chunk-packing test that actually
      packs, plus the exact-budget boundary case.
- [ ] **W17** — redact `userinfo` and `query` from the OTLP URL used in `target/1` and messages.
- [ ] **W18** — bind published ports to `127.0.0.1` for all five services (settle the
      WARNING-vs-S5 severity split first).
- [ ] **W19** — `--no-deps` for the `integration` job, or split the collector.
- [ ] **W20** — per-sink resource attribute, or correct `prometheus.yml:16-19` so it stops
      contradicting `collector.yaml:75-78`.
- [ ] **W21** — `restart: unless-stopped` on `otel-collector` (never on the init containers).
- [ ] **W1, W2, W3, W5, W6** — decide delta `min`/`max` semantics; `:exit` guard in the Pub/Sub
      transport; re-init a dead transport after N identical faults; explicit `shutdown:` plus a
      bounded shutdown export; `status/1` fallback → `:error`.
- [ ] **W8–W16** — test-suite gaps (byte-size assertion, real retry assertion, non-vacuous delta
      assertion, schema-derived Avro reader, Avro under `:delta`, series-tied substring
      assertions, mid-batch failure, `terminate/2` flush + `close/1`).
