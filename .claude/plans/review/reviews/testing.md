# Test Review: `test/sink_push_test.exs`, `test/encoding_test.exs`, `test/integrations_transport_test.exs`, `test/grafana_test.exs`

## Summary

Judged by "would it fail if the behaviour regressed?", most of these tests earn
their place: the delta-checkpoint pair (`sink_push_test.exs:147`, `:166`) reads
real numbers off the wire through an independent protobuf reader, and the
integrations tests pin traps that would otherwise produce quietly wrong counts.

Three things do not hold up. The chunking tests never exercise the branch they
exist for; the "retries" test asserts nothing that can fail; and the Avro
reader, while independent of the encoder, is *not* independent of the schema,
which leaves the schema↔encoder contract — the likeliest Avro bug — unguarded.

I found no remaining instance of the already-fixed bug shape (a filter missing
the `caliper_` prefix asserting over an empty list). Every `Enum.filter`,
`Enum.any?` and `for` in the four files was checked; the one surviving vacuity
is W4 below, and it is vacuous-on-regression rather than vacuous today.

## Iron Law Violations

None. `async: false` is correct and *required* on all three new files (see S10);
`grafana_test.exs` is correctly `async: true`. No Mox, no factories, no
`Process.sleep`, no mocking of internal modules — the `Recorder`/`Flaky`
transports are hand-written stubs at a declared `@behaviour` boundary
(`Caliper.Sink.Transport`), which is exactly right.

## Issues Found

### Warnings

- [ ] **`test/sink_push_test.exs:123-139` — the chunk-packing branch has zero
      coverage, in both tests that exist to cover it.**
      `Push.chunk/2` computes `budget = max(max_bytes - envelope_allowance(), 1)`
      with `envelope_allowance/0 == 4_096` (`lib/caliper/sink/push.ex:234`,
      `:264`). The first test passes `100` → budget `1`; the second passes
      `4_200` → budget `104` against metrics of 50/10_000/50 bytes. In *both*,
      `size + metric_size > budget` is true for every metric after the first, so
      every metric lands in its own chunk and the accumulating clause
      (`push.ex:252-253`, `true -> {chunks, [metric | current], size + …}`) is
      never taken. A regression that started a new chunk unconditionally — i.e.
      chunking that never packs, the degenerate "one request per metric" that
      the chunking exists to avoid — passes the whole suite.
      *Fix:* add a case above the allowance, e.g. ten 10-byte metrics with
      `Push.chunk(metrics, 4_096 + 25)`, and assert the grouping
      (`assert length(chunks) == 4`), not just `Enum.concat/1`.

- [ ] **`test/sink_push_test.exs:103-121` — the split test never checks that a
      part is actually under the limit.**
      It asserts `length(payloads) > 1` and that each part decodes, but nothing
      asserts `byte_size(payload) <= 4_100`. The stated invariant is "stays
      under the broker's message limit"; dropping or mis-signing
      `envelope_allowance()` would emit oversized requests that Kafka rejects at
      runtime while this test stays green.
      *Fix:* `for payload <- payloads, do: assert byte_size(payload) <= 4_100`.

- [ ] **`test/sink_push_test.exs:196-241` — "…and retries" is not asserted; the
      only non-trivial assertion is tautological.**
      `Push.flush/2` is `GenServer.call(:flush)` and `handle_call(:flush, …)`
      replies `:ok` unconditionally, success or failure (`push.ex:122-125`). So
      `assert :ok = Push.flush(Reporter, Flaky)` (line 239) cannot fail.
      `Flaky.send/2` (line 213) is `do: :ok` and records nothing, so no
      assertion observes a payload ever reaching the transport after
      `Flaky.allow()`. The test therefore proves only `Process.alive?/1`. A
      regression in `export/1`'s disconnected clause (`push.ex:144-151`) that
      stopped re-calling `connect/1` — the actual lazy-retry mechanism — would
      pass.
      *Fix:* give `Flaky` the same recording Agent as `Recorder`; assert
      `Flaky.sent() == []` before `allow()` and `Flaky.sent() != []` after.
      (The same `:ok = flush()` appears at lines 150/158/171/184/186, but there
      the real assertion is `Recorder.sent()`, so it is only noise.)

- [ ] **`test/encoding_test.exs:132-146` — the delta test asserts nothing if the
      second encode is empty, and never asserts the exemption it documents.**
      The body is `for metric <- decode_metrics(metrics), do: assert
      Map.has_key?(metric, "gauge")`. If `Json.encode/2` returned `[]` for the
      second window the loop body never runs and the test passes. It is
      non-vacuous *today* only because the fixture's `poll every: 50` block
      (`test/support/fixtures.ex:33-39`) guarantees gauges in the snapshot —
      an incidental property of the fixture, not of the test. The stated rule
      ("gauges are exempt: a gauge is a reading, so it is reported every time")
      is consequently unverified: an encoder that suppressed *everything* under
      `:delta`, gauges included, is green.
      *Fix:* `decoded = decode_metrics(metrics)`, then
      `assert Enum.any?(decoded, & &1["gauge"])` alongside the existing loop.

- [ ] **`test/encoding_test.exs:154-170` + `:265-288` — the Avro reader is
      independent of the encoder but not of the schema, so the schema↔encoder
      contract is untested.**
      `read_record/1` hardcodes the field order (name, description, unit, kind,
      temporality, monotonic, start, time, resource, attributes, value) and
      `read_value/2` hardcodes the union branch indices 1=long, 2=double,
      3=Histogram, 4=ExponentialHistogram. The schema test next to it checks
      only *membership* — `"null" in branches`, `"long" in branches`,
      `"double" in branches` (lines 163-165), `"Histogram" in records` (168) —
      and never inspects `"symbols"` for the `Kind`/`Temporality` enums.
      `Caliper.Avro.Schema` itself warns that "reordering these silently
      reinterprets every value ever written" (`lib/caliper/avro/schema.ex:120-126`),
      yet reordering the union in `@schema` without touching `@long`/`@double`,
      or reordering `Kind`'s `symbols`, changes what every real Avro consumer
      decodes while leaving both tests passing: the schema test is
      order-agnostic and the encode test agrees with the *encoder*. Same for the
      record's field order. This is the one place where the two readers encode
      the same assumption twice.
      *Fix:* derive the reader from `Avro.Schema.schema()` (walk
      `schema["fields"]` and the union list), or at minimum assert positions:
      `assert Enum.at(branches, 1) == "long"`, `Enum.at(branches, 2) == "double"`,
      `Enum.at(kind["symbols"], 2) == "HISTOGRAM"`, and that the field-name list
      equals the order `read_record/1` assumes.

- [ ] **`test/encoding_test.exs:172-207` — Avro is never encoded under `:delta`,
      and `temporality`/`monotonic` are read and discarded.**
      Every Avro test calls `Avro.Encode.encode(snapshot(), state())` with the
      cumulative default (`state/0`, lines 43-50). `read_record/1` throws away
      `temporality` (line 270) and `monotonic` (line 271). A counter row stamped
      `DELTA` under a cumulative sink, or `monotonic: false`, is invisible — and
      for a warehouse consumer that is exactly the "wrong numbers, no error"
      failure the moduledoc says these tests exist to catch. One
      `state(temporality: :delta)` test asserting the enum index and the delta
      value would close it.

- [ ] **`test/integrations_transport_test.exs:124-145` — "absent on success and
      present on failure" would pass if the attribution were swapped.**
      Two events are emitted (`method="ok"` and `method="bad"`) and the
      assertions are two bare substring checks against the whole scrape
      (`out =~ failure_stage="none"`, `out =~ failure_stage="local_pre_send"`).
      Neither is tied to a series, so an integration that attached
      `local_pre_send` to the success and `none` to the failure — the precise
      inversion the test is named after — passes.
      *Fix:* use `value/1` with the full prefix, e.g.
      `value(~s(grpc_rpcs_total{service="s",method="ok",…failure_stage="none"))`.

- [ ] **`test/integrations_transport_test.exs:73-88` — same shape for status
      mapping.** Statuses 5 and 14 are emitted in one loop and the test asserts
      only that `status="not_found"` and `status="unavailable"` both appear
      somewhere. A mapping that returned `unavailable` for 5 and `not_found` for
      14 is green. Emit one event per assertion, or assert the full series.
      (`:92` and `:107` use the same substring style but emit a single event, so
      there they are tied to the right event and are fine.)

- [ ] **Missing: a transport that fails *mid-batch*.** `send_all/3` halts on the
      first failing chunk and `export/1` then retains the checkpoint for the
      whole snapshot (`push.ex:177-192`) — the documented all-or-nothing
      trade-off that makes `:delta` double-count on partial failure and is the
      stated reason both broker sinks default to `:cumulative`. `Recorder` can
      only fail everything (its `fail` flag, lines 31/38-43), so no test covers:
      chunk 1 accepted, chunk 2 rejected → checkpoint retained, chunk 1's
      payload already on the wire. That behaviour is load-bearing for the
      documented default and currently rests on reading the code.
      *Fix:* make `Recorder.fail/1` take a count or an `after: n` so it accepts
      `n` payloads then fails, then assert `length(Recorder.sent()) == 1` and
      that the next successful export repeats the first chunk's points.

- [ ] **Missing: `terminate/2` flush and `close/1`.** `sink_push_test.exs:47-49`
      explains that the recorder is supervised *precisely* so the shutdown
      export does not crash — but no test asserts the shutdown export happens.
      Assertions all run before the sink terminates, so if `terminate/2`
      (`push.ex:128-138`) stopped exporting, every test still passes and the
      last window is silently dropped on every deploy. The optional `close/1`
      callback is likewise never exercised: neither `Recorder` nor `Flaky`
      defines it, so only the `function_exported?/3`-false path runs.
      *Fix:* in one test, `emit(2)` then `stop_supervised!(…)` the sink and
      assert the extra payload arrived; give `Recorder` a `close/1` that records.

### Suggestions

- [ ] `test/sink_push_test.exs:80-92` — `point_count/1` counts **metrics**, not
      data points. The final `Enum.count(fn {tag, _} -> tag == 2 end)` runs over
      `ScopeMetrics` fields, where tag 2 is `metrics`; `NumberDataPoint` is one
      level further in. Harmless because it is only used as `> 0`, but the name
      and the comment ("the number of data points a payload carries") are wrong
      and will mislead the next person who reuses it.
- [ ] `test/sink_push_test.exs:285-287` — the comment says Gauge (field 5) is
      walked too; the code only descends field 7 (Sum). The code is right and
      the comment is wrong: descending field 5 would add the fixture's poller
      gauges (`uptime` 42, two `queue_depth` 7s) to every window and break the
      `== 8` / `== 5` / `== 3` assertions. Worth saying so — that exclusion is
      *why* those numbers are stable.
- [ ] `test/sink_push_test.exs:95-101` — "an export that fits is one payload"
      asserts only `length(…) == 1`; a sink that sent one *empty* request
      passes. `assert point_count(hd(Recorder.sent())) > 0` costs nothing.
- [ ] `test/sink_push_test.exs:197` — `defmodule Flaky` inside a test body
      leaks a global module and warns on redefinition when the file is reloaded
      or run with `--repeat-until-failure`. Move it beside `Recorder`.
- [ ] `test/integrations_transport_test.exs:216-224` — pins the exact element
      order of `client_connections/1` (`:connected` before `:dead`). A harmless
      reordering fails the test for no behavioural reason; compare sorted lists
      or `MapSet`s.
- [ ] `test/integrations_transport_test.exs:38-47` — `lines/1`/`value/1` match
      on a string prefix, which pins *label order* in the exposition. That is a
      defensible wire contract, but a label-order change fails ~15 tests at once
      with "expected 1, got nil", which reads as a counting bug rather than a
      formatting change. A short comment on `lines/1` saying the order is
      deliberate would save the next debugging session.
- [ ] `test/integrations_transport_test.exs:299-303` — this is the correct form
      of the bug that was already fixed: `lines/1` supplies the `caliper_`
      prefix and the result is asserted **non-empty with a message**, so an
      empty filter fails loudly instead of passing. No change needed; noting it
      as the pattern the others should follow.
- [ ] `test/encoding_test.exs:72-73` —
      `assert "caliper_signups" in names or Enum.any?(names, &String.contains?(&1, "signups"))`:
      the `or` makes the exact-name check unenforceable, so the test tolerates
      any name containing "signups". Pick the exact assertion.
- [ ] `test/encoding_test.exs:43-50` — `state/0` hand-builds the sink state map
      rather than deriving it from `Push.init/1`. If a default drifts (e.g.
      `histograms` flips to `:explicit`) these tests keep asserting the old
      behaviour while the real sink does something else. Asserting once that the
      two agree would pin it.
- [ ] `test/grafana_test.exs:331-347` — solid test, and the comment's claim is
      accurate (`ci.yml:235-252` does re-run `mix caliper.dashboard --check` for
      both `demo.json` and `demo-llm.json`). Two notes: `assert decoded["panels"]
      != []` also passes for `nil` (the following `Enum.any?/2` catches that, but
      by raising rather than failing with the message), and requiring a heatmap
      in *every* dashboard makes any future histogram-free dashboard a test
      failure rather than a deliberate choice.
- [ ] **`async: false` is correct and necessary** on all three new files, and
      worth a one-line comment saying why: `Caliper.Test.Fixtures.Reporter`
      registers under its module name and attaches `:telemetry` handlers keyed
      by reporter, and both `encoding_test.exs:22` and `sink_push_test.exs:46`
      `start_supervised!(Reporter)` — concurrently they would collide on the
      registered name and the handler ids. `sink_push_test` additionally
      registers the `Recorder` and `Flaky` Agents and the
      `Reporter.Recorder` GenServer under global atoms, and
      `integrations_transport_test` attaches handlers for globally-named events
      (`[:grpc, :client, :rpc, :stop]`, `[:brod, :produce_request_sent]`).
      Making any of them async would require a per-test unique reporter module;
      not worth it. `grafana_test.exs:2` is `async: true` and only reads
      compile-time metadata, which is right.
- [ ] Uncovered paths worth a cheap test each: `export/1`'s `metrics == []`
      branch, which still commits the checkpoint (`push.ex:170-171`); and the
      whole fault-collapsing block (`push.ex:275-310`) — one warning per run of
      identical failures, a 5-minute heartbeat, a recovery line carrying the
      miss count. That is ~40 lines with a monotonic clock and a signature
      comparison, and the "failing transport" test (`sink_push_test.exs:181`)
      already walks fail → recover without a single `capture_log` assertion.

### Pre-existing (noted, not analysed)

- [ ] `test/grafana_test.exs:232-237` — `for variable <- dashboard["templating"]["list"], …`
      asserts nothing if no `custom`/`query` variable survives the filter;
      unchanged in this diff.
