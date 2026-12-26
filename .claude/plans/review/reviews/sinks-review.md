# Review — Kafka/Pub/Sub sinks, JSON + Avro encodings, three integrations

**Scope:** `v0.4.0..HEAD` (`46c901f`, `cc4e9e6`) — 43 files, ~2 400 lines of new library code.
**Panel:** elixir-reviewer, testing-reviewer, security-analyzer, deployment-validator.
**Requirements coverage:** NOT AVAILABLE — no task ID or plan file detected on `master`.

## Verdict: REQUIRES CHANGES

2 BLOCKER · 9 WARNING (after filtering) · suggestions grouped.

Both blockers are in code added by this diff, both produce **silently wrong
output rather than a failure**, and neither is caught by the 262-test suite.

---

## Blockers

### B1 — `global_tags` are dropped by the `:otlp_json` and `:avro` encodings

`lib/caliper/point.ex:130`

```elixir
labels: Enum.zip(metric.tags, Tuple.to_list(series.tags))
```

`series.tags` is the per-metric dense tuple. It has never carried
`global_tags`; the globals are merged into the *pre-rendered* forms instead —
`registrar.ex:229-233` for Prometheus labels and `registrar.ex:244-246` for
OTLP attributes.

So the two renderers that consume `point.labels` lose them:

| Path | Global tags |
|---|---|
| Prometheus text (`render_labels/3`) | ✅ |
| OTLP protobuf (`otlp_attrs/3`) | ✅ |
| **OTLP JSON** (`otlp/json.ex:159`) | ❌ dropped |
| **Avro** (`avro/encode.ex:54`) | ❌ dropped |

**Failure mode:** a reporter configured with `global_tags: [env: "prod"]`
exports, over Kafka or Pub/Sub in JSON or Avro, series that are
indistinguishable from staging's. A consumer grouping by name + attributes
silently merges two environments into one number. Nothing errors.

Not caught because no test configures `global_tags:`.

### B2 — `to_string/1` on a label value can crash the export loop

`lib/caliper/otlp/json.ex:163` and `lib/caliper/avro/encode.ex:171`

The library owns a total converter, `Naming.to_str/1` (`naming.ex:172-187`),
whose last clause is `inspect(value)` — it cannot fail. Both new encoders use
`to_string/1` instead, which raises `Protocol.UndefinedError` on a tuple, map
or pid, and silently mangles a charlist (`[104, 105]` → `"hi"`, where
`to_str/1` gives `"104,105"`).

**Failure mode:** the raise lands in `Push.export/1`, which has no rescue. The
sink dies, `prev` is lost, and under `temporality: :delta` the next export
emits the entire cumulative value as a single delta — a spike — and then
repeats every interval.

A dynamic tag whose extractor returns a non-binary is enough; the OTLP
protobuf path already handles this correctly via `otlp_attrs/3`.

---

## Warnings

| # | Finding | Location |
|---|---|---|
| W1 | Pub/Sub's `send/2` has no `catch :exit` guard; Kafka's does (`kafka.ex:183`). `pubsub_grpc` re-raises non-Gun exits, so a pool exit kills the sink and loses `prev` — the B2 consequence by another route. | `sink/pubsub.ex:131` |
| W2 🔺 | `envelope_allowance/0` is an unmeasured 4096 constant. User resource attributes exceeding it make every export fail permanently (chunks sized to a budget that cannot fit the envelope). Flagged independently by two agents. | `sink/push.ex:231` |
| W3 | No transport re-initialisation after a post-boot death — lazy connect only runs while `transport_state` is `nil`; a transport that dies later is never rebuilt. | `sink/push.ex:94` |
| W4 | `terminate/2` exports with no shutdown budget; a slow broker can exceed the supervisor's shutdown timeout. | `sink/push.ex:132` |
| W5 | Chunk-packing branch has **zero** coverage: both tests use budgets of 1 and 104 bytes, so every metric lands alone and `push.ex:252-253` never runs. | `test/sink_push_test.exs:123` |
| W6 | The split test never asserts the resulting payloads are under the limit — the limit itself is unverified. | `test/sink_push_test.exs:103` |
| W7 | "and retries" asserts nothing falsifiable: `flush` replies `:ok` unconditionally and the fake transport records nothing. Only `Process.alive?` is real. | `test/sink_push_test.exs:196` |
| W8 | The Avro test reader is independent of the encoder but **not of the schema** — field order and union indices are hardcoded. Reordering the union (which `schema.ex:120` itself calls the wire contract) breaks every consumer with all tests green. | `test/encoding_test.exs:265` |
| W9 | OTLP endpoint URL is logged verbatim on failure; userinfo-in-URL (`https://user:token@gateway/...`) is a shape vendors document. An hour-long outage writes it ~12 times. Ironically `OTEL_EXPORTER_OTLP_HEADERS` *is* protected. | `sink/otlp.ex:114,146` → `push.ex:308` |
| W10 | Docker ports bind `0.0.0.0`: on a shared LAN this exposes Grafana with anonymous **Admin** and Prometheus with `--web.enable-lifecycle` + remote-write. Dev stack, but one `127.0.0.1:` prefix away from safe. Severity disputed: security said WARNING, deploy said SUGGESTION. | `docker/docker-compose.yml:16,50,128` |
| W11 | `prometheus.yml:16-19` claims resource attributes separate the transports. Verified false — resource is built once per reporter, so `:8889` shows one series for two live transports. Numbers stay correct, but **a dead transport becomes invisible**, which is the one thing this stack exists to show. | `docker/prometheus/prometheus.yml:16` |
| W12 | No `restart:` policy, and the Kafka receiver is the first component here that exits the collector process at `Start`. A broker blip leaves the collector permanently dead while everything else looks healthy. | `docker/docker-compose.yml` |
| W13 | CI's `up -d prometheus otel-collector` now transitively boots Kafka and a measured 1.0 GB emulator. The OTLP integration tests — now the *only* encoder check since `protobuf` was dropped — go red on unrelated broker failures. Comment at `ci.yml:381` is stale. | `.github/workflows/ci.yml:384` |

🔺 = flagged independently by two agents.

## Pre-existing (not introduced here)

- `subtract/2` leaves `min`/`max` untouched, so a **delta** histogram reports
  lifetime min/max rather than the window's. Moved unchanged from the old
  OTLP encoder into `point.ex:202`; it predates this diff.

## Suggestions (grouped)

- **Docs vs reality:** Pub/Sub receiver is lazy not eager (`docker-compose.yml:177`); 409-as-success on the subscription PUT; `prometheus.yml` comment contradicts `collector.yaml:75-78`.
- **Supply chain:** image tags are mutable while Actions are SHA-pinned; `brod` requires CMake on build hosts.
- **Tests:** add mid-batch chunk failure, `terminate/2` flush + `close/1`, and assert the documented gauge exemption in the delta test.
- **Naming/duplication:** service and container name duplication across compose.

---

## Verified correct

Each of these was a plausible defect in the brief and took real reading to clear:

- **Avro:** zigzag/varint, long-encoded union indices matching schema branch order, array/map block framing, OCF header, `double/1` on integers.
- **OTLP JSON:** int64-as-string mapping, lowerCamelCase, `request/3` with an empty metric list produces valid JSON.
- **Push loop:** `chunk/2` strictness and the oversized-single-metric path, the `delta == 0 and has_key?` guard, `prev` boundedness, no process-dictionary use, timer discipline, shutdown ordering.
- **Histograms:** no double-scaling (`prom_view` is already in export units).
- **Security:** `details` is never read, and upstream's derived `Inspect` closes the `inspect(error)` fallback too; no credential or user data reaches a label; cardinality is capped with over-cap writes folding into one overflow series (`store.ex:131,140-148`); `init.sh` has no injection.
- **Deploy (executed, not inferred):** Kafka dual listeners proved from the host with the project's own `brod` (`produce_sync :ok`, advertised `localhost:29092`); both collector encoding names proved against the real binary (`bogus_enc` rejected); cold `up -d` reaches all conditions with `restarts=0`.
- **Advisory ignore is justified, and the comment understates it:** the defect is in *cowlib*, and this tree resolves cowlib 2.24.0 — the fixed `escape_string/2` is genuinely compiled in.
- **`skip_code_autolink_to`** is a 3-string allowlist; it masks nothing.
