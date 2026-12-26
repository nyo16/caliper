# Deployment Validation: Caliper `v0.4.0..HEAD` — dev stack, CI, build config

Scope: `docker/docker-compose.yml`, `docker/otel/collector.yaml`, `docker/pubsub/init.sh`,
`docker/prometheus/prometheus.yml`, `.github/workflows/ci.yml`, `mix.exs`,
`.dialyzer_ignore.exs`.

## Summary

Docker **was** available, so this is not a static review: every claim marked *(verified)* below
was executed against the pinned images. The three headline design decisions all hold up —
the Kafka dual-listener story is correct, both collector encoding names are correct, and the
advisory ignore is justified and in fact more defensible than the comment argues. The real
findings are CI coupling, one missing restart policy that the new Kafka receiver makes
load-bearing, and one documentation claim the library cannot deliver.

**Production checklist is not applicable.** Caliper is a library: there is no `runtime.exs`,
no application `Dockerfile`, no release, no k8s manifests. Iron Laws 1–4 and 6 have no subject
here. Iron Law 5 (no CPU limits) is satisfied — no `cpus`/`cpu_quota`/`deploy.resources` key
appears anywhere in the compose file.

| Area | Status |
|---|---|
| Kafka dual listeners | ✅ verified end to end |
| Startup ordering | ✅ verified cold-start, 0 restarts |
| Collector receivers/encodings | ✅ verified against `0.117.0` incl. negative controls |
| Pipeline wiring / restart data loss | ✅ correct; one caveat below |
| Restart policies | ⚠️ none; new hard-failing receiver makes this matter |
| Image pinning | ⚠️ mutable tags while Actions are SHA-pinned |
| CI advisory ignore | ✅ justified; one unverifiable sentence in the comment |
| `skip_code_autolink_to` | ✅ does not mask genuine doc errors |

**Blockers: none.**

---

## Warnings

### W1 — The `integration` CI job now transitively boots Kafka and a ~1 GB emulator

- **Location**: `.github/workflows/ci.yml:384`; `docker/docker-compose.yml:174-183`
- **Problem**: the step is still `docker compose -f docker/docker-compose.yml up -d prometheus
  otel-collector`, and the comment above it (`ci.yml:381-382`) still says the only container
  trimmed is Grafana. That is now wrong. `otel-collector` gained
  `depends_on: kafka-init: service_completed_successfully` and
  `pubsub-init: service_completed_successfully`, and `docker compose up` starts dependencies
  unless `--no-deps` is given. The job therefore now also pulls and starts `kafka`,
  `kafka-init`, `pubsub-emulator` and `pubsub-init` — including
  `gcr.io/google.com/cloudsdktool/google-cloud-cli:596.0.2-emulators`, which `docker images`
  reports locally at **1.0 GB**, plus a 411 MB JVM broker.
- **Failure mode**: the `:integration` tests are, per the comment at `ci.yml:348-353`, the only
  proof that the hand-written OTLP protobuf encoder emits bytes a real collector accepts and
  that exponential histograms survive as Prometheus native histograms. Those assertions now go
  red when Kafka or the Pub/Sub emulator is unavailable for reasons unrelated to OTLP — a
  registry stall on a 1 GB image, a runner short on disk, a broker that misses its health
  window. The dependency fan-out of that job went from 1 service to 5, and the removal of
  `protobuf` from `mix.exs:101` means this job is now the *only* independent check on the
  encoder (previously there was also a real protobuf library in dev/test). Making it flakier
  and making it load-bearing happened in the same commit.
- **Note**: this is a robustness/cost problem, not a timeout. `docker compose up -d` blocks
  until `depends_on` conditions are satisfied, so the 60×1 s wait loop at `ci.yml:388-394` is
  not the thing that would expire; the time is paid in the un-timed `up -d` step.
- **Fix**: `up -d --no-deps prometheus otel-collector` with a collector config that drops the
  two broker receivers, or move the broker receivers into a second collector service so the
  OTLP assertions keep a single dependency.

### W2 — `prometheus.yml` tells the reader to use resource attributes to separate the transports; nothing produces distinguishing attributes *(verified false)*

- **Location**: `docker/prometheus/prometheus.yml:16-19`; `lib/caliper/reporter.ex:155-165`;
  `lib/caliper/sink/push.ex:72`; `docker/otel/collector.yaml:51-52, 74-78`
- **Problem**: the new comment reads *"OTLP/HTTP, Kafka and Pub/Sub all carry the same OTLP
  payload and the collector merges them onto one exposition endpoint, so they need no scrape
  target of their own; use the OTLP resource attributes to tell the transports apart."*
  The resource map is built **once per reporter** by `Caliper.Reporter.resource/2` and handed
  to every sink inside the snapshot (`Snapshot.resource`); `Caliper.Sink.Push` exposes no
  `:resource` option and its scope is the constant `{"caliper", vsn}` (`push.ex:72`). All three
  push sinks therefore emit **byte-identical** resource attributes and scope. There is no
  attribute to tell them apart by.
- **Verified**: ran the library against the live stack with the OTLP sink *and* the Kafka sink
  attached to one reporter, flushed both, then read `:8889`:

  ```
  OTLP flush: :ok
  KAFKA flush: :ok
  # HELP caliper_demo_requests_total Requests served
  caliper_demo_requests_total{job="caliper",method="GET",service_name="caliper",
    service_version="0.4.0",status="200",telemetry_sdk_language="erlang",
    telemetry_sdk_name="caliper"} 1
  ```

  One series, not two. The Kafka path did deliver — consumer group
  `caliper-otel-collector` sat at `CURRENT-OFFSET 26 / LAG 0` — but its contribution is
  indistinguishable from the HTTP one at the exposition endpoint.
- **Failure mode**: numbers are *not* corrupted. Every sink reads the same cumulative storage,
  so the colliding series carry the same value and a reader sees a correct number. The loss is
  observability of the transports themselves: **if the Kafka or Pub/Sub sink silently stops
  exporting, the series stays fully populated by the OTLP sink and the dashboard looks
  perfect.** That is precisely the property this stack was extended to demonstrate, and it is
  the one thing it cannot show. A reader who follows the comment's advice will look for an
  attribute that is not there.
- **Fix**: either add a per-sink resource/attribute override so each transport stamps itself
  (and then the single scrape target genuinely suffices), or give each transport its own
  collector pipeline + exposition port and a scrape job each, and correct the comment. If
  neither is wanted, the comment should say outright that the transports are *not*
  distinguishable downstream — which is exactly what `collector.yaml:75-78` already says
  (`"a metric is indistinguishable downstream"`), so the two files currently contradict each
  other.

### W3 — No `restart:` policy anywhere, and the new Kafka receiver hard-fails at startup *(verified)*

- **Location**: `docker/docker-compose.yml` — no `restart:` key on `prometheus`, `kafka`,
  `pubsub-emulator`, `otel-collector` or `grafana`; the new `kafka` receiver at
  `docker/otel/collector.yaml:16-23`
- **Verified**: with the broker unreachable, the collector does not degrade — it exits:

  ```
  error  graph/graph.go:426  Failed to start component
    {"error": "kafka: client has run out of available brokers to talk to:
     dial tcp: lookup kafka ... no such host", "type": "Receiver", "id": "kafka"}
  Error: cannot start pipelines: kafka: client has run out of available brokers to talk to
  ```

  The container's own log history also shows the same outcome from the exporter side on a
  previous run — `dial tcp: lookup prometheus ... no such host` followed by
  `Error: failed to shutdown service after error: failed to shutdown pipelines: EOF` — and the
  container stayed exited.
- **Failure mode**: `docker compose restart kafka`, a broker OOM, or stopping Prometheus for a
  moment leaves `otel-collector` **permanently dead** with no automatic recovery, while
  `docker compose ps` shows every other service healthy and Prometheus keeps scraping a target
  that is simply gone. Before this change the collector's only start-time dependency was its
  own listeners, so the absence of a restart policy was nearly unobservable; the Kafka receiver
  is the first component in this stack that fails hard at `Start`, which converts a latent
  omission into a routine one.
- **Fix**: `restart: unless-stopped` on `otel-collector` (and arguably on `kafka`,
  `prometheus`, `pubsub-emulator`). It must **not** be added to `kafka-init`/`pubsub-init` —
  see V4.

---

## Suggestions

### S1 — `docker-compose.yml:177-179` states both broker receivers fail at startup; only Kafka does *(verified false for Pub/Sub)*

The comment justifies waiting on `service_completed_successfully` with *"The Kafka and Pub/Sub
receivers fail at startup, not lazily, if their topic/subscription is missing."* Ran the
collector with **no emulator at all** (`endpoint: pubsub-emulator:8085` unresolvable, no
`PUBSUB_EMULATOR_HOST`): it started cleanly, logged no error, and ran for the full 39 s probe.
Only the Kafka receiver aborts the process. The *configuration* is still right — waiting for
`pubsub-init` avoids a receiver that silently pulls a non-existent subscription forever, which
is arguably worse than a crash — but the stated reason is half wrong, and a future reader may
rely on it (e.g. to conclude the Pub/Sub path is self-announcing when it is not).

### S2 — `init.sh:26` treats 409 on the *subscription* PUT as success

`docker/pubsub/init.sh:21-29` accepts `200|409`. For the topic that is exactly right. For the
subscription it conflates *"already exists"* with *"already exists, bound to a different
topic"*: Pub/Sub returns `ALREADY_EXISTS` either way, the script prints success, the collector
attaches to a subscription that will never receive Caliper's messages, and every container is
green with an empty dashboard. Unreachable against the in-memory emulator as configured (state
dies with the process, `compose:138-139`), so this only bites a long-lived emulator or a real
project. A `GET` of the subscription and a comparison of its `topic` field would close it.

### S3 — Topic/subscription/project names are duplicated across four files with no check

`docker/pubsub/init.sh:14-16` (defaults) vs `docker/otel/collector.yaml:33-34`;
`docker-compose.yml:101` (`otlp_metrics`) vs `collector.yaml:18` vs
`examples/demo/lib/demo/application.ex` (`topic: "otlp_metrics"`, `topic: "caliper-metrics"`,
`project_id: "caliper-demo"`). All four currently agree — I checked each. A rename in one place
produces a stack that starts healthy and moves no data. Notably, `ci.yml:206-254` already
guards exactly this class of drift for the generated dashboards and integration docs; the
transport names have no equivalent guard.

### S4 — Images pinned by mutable tag while Actions are pinned to commit SHAs

`docker-compose.yml:5, 47, 92, 117, 141, 157, 186` use `prom/prometheus:v3.1.0`,
`apache/kafka:3.9.0`, `gcr.io/.../google-cloud-cli:596.0.2-emulators`,
`curlimages/curl:8.11.1`, `otel/opentelemetry-collector-contrib:0.117.0`,
`grafana/grafana:11.5.1`. Every one is a re-pushable tag. Meanwhile `ci.yml:27, 29, 35`
pin Actions to 40-hex SHAs with the tag in a trailing comment, and `ci.yml:509-508` explains
that choice as *"a moved tag cannot inject code here"*. The collector image runs inside the
`integration` CI job, so the same argument applies to it verbatim. `image: repo@sha256:…`
(tag kept in a comment) would make the rigor uniform.

### S5 — Two new unauthenticated services published on all host interfaces

`docker-compose.yml:50` publishes `29092:29092` — a PLAINTEXT broker with no ACLs — and
`:128` publishes `8085:8085` — an emulator with authentication disabled by construction. Both
bind every host interface. This matches the pre-existing style (`9090`, `3000`, `4317/4318`
are published the same way, and Grafana already runs anonymous-Admin at `:191-195`), so it is
not a regression, but an open write-capable broker is a larger surface than a read-only
Prometheus. `127.0.0.1:29092:29092` and `127.0.0.1:8085:8085` cost nothing here: the demo
dials `{"localhost", 29_092}` and the collector reaches both over the compose network, not
via the published port.

### S6 — `test_newest_deps`' "Resolved versions" grep was not extended with the new deps

`ci.yml:343` greps a fixed allowlist of package names, and `brod`/`pubsub_grpc` were not added.
Those two are declared `>= 4.0.0` / `>= 0.9.0` (`mix.exs:76-77`) — open upper bounds, which is
the deliberate house style and exactly why that job exists. They are therefore among the most
interesting versions to have printed when the job goes red, and they are the ones missing.

### S7 — `Caliper.Sink.Kafka` silently requires a C/CMake toolchain

`mix.lock:8` shows `brod` building via `[:cmake, :rebar3]` (`crc32cer` is a NIF). Opting into
the Kafka sink therefore imposes a native build on consumers — including Alpine/musl release
images, where this is the classic failure. CI's `ubuntu-latest` has cmake, so nothing is red.
The `mix.exs:73-77` comment justifies the deps on the *runtime* axis ("neither is on the observe
path") but says nothing about the build axis, and `lib/caliper/sink/kafka.ex`'s `@moduledoc`
options list (`:83-90`) does not mention it either. One sentence would save a consumer a
confusing build failure.

### S8 — `.dialyzer_ignore.exs:29` is a file+category filter, not a line filter

`{"lib/caliper/sink/pubsub.ex", :pattern_match_cov}` masks *any* future `pattern_match_cov`
in that file, not just the one the comment describes. The justification for the entry itself is
sound and `list_unused_filters: true` will flag it if upstream's spec is fixed — but it will not
flag a *second*, genuine coverage warning appearing in the same file behind it. A
`{file, :pattern_match_cov, line}` 3-tuple narrows it. Low priority; the file is 270 lines.

---

## Verified correct — with evidence

### V1 — Kafka dual listeners *(verified from the host with the project's own `brod`)*

`docker-compose.yml:64-69` is internally consistent: all three listener names
(`DOCKER`, `HOST`, `CONTROLLER`) appear in `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`;
`CONTROLLER` is correctly **absent** from `KAFKA_ADVERTISED_LISTENERS` (KRaft derives the
controller's advertised address from `listeners`, and `advertised.listeners` may name only
broker listeners); `KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093` matches both
`KAFKA_NODE_ID: 1` and the controller listener's bind address; and
`KAFKA_INTER_BROKER_LISTENER_NAME: DOCKER` names a mapped broker listener. The in-container
quorum confirms the derivation:

```
CurrentVoters: [{"id": 1, ..., "endpoints": ["CONTROLLER://localhost:9093"]}]
```

The load-bearing question — *is the advertised address a host client receives one the host can
actually dial?* — was answered by running `brod` on the host against `localhost:29092`:

```
METADATA: brokers: [%{port: 29092, host: "localhost", node_id: 1, rack: ""}]
          topics:  otlp_metrics / partition 0 / leader_id: 1 / error_code: :no_error
PRODUCE:  :ok   ("client :probe connected to localhost:29092")
```

Bootstrap on the `HOST` listener returns `localhost:29092`, the reconnect to the partition
leader resolves, and `produce_sync` succeeds. The in-Docker half is confirmed by V5. The long
comment at `:28-45` is accurate, including the claim about a 0.0.0.0 controller listener and
the reason the log dir is left unpersisted (no volume is mounted for `kafka`, as described).

### V2 — Both collector encoding names are correct *(verified; `validate` is **not** sufficient)*

`docker compose config -q` exits 0 and
`otelcol-contrib validate --config=…` exits 0 — but so does a config containing
`encoding: bogus_enc`, so neither proves anything about encoding names. Checked by running the
real binary from `otel/opentelemetry-collector-contrib:0.117.0`:

| config | result |
|---|---|
| `kafka: encoding: otlp_proto` (`collector.yaml:19`) | accepted — proceeds to broker dial |
| `kafka: encoding: bogus_enc` | `unrecognized encoding` |
| `googlecloudpubsub: encoding: otlp_proto_metric` (`:35`) | accepted — receiver starts and runs |
| `googlecloudpubsub: encoding: otlp_proto_metrics` | `metric encoding otlp_proto_metrics is not supported. supported encoding formats include [otlp_proto_metric]` |

Both receivers are valid for the metrics pipeline in this exact image version, both names are
right, and the comment's explanation of *why* they differ (`:25-27`) is correct — the Pub/Sub
receiver's enum is per-signal and singular, the Kafka receiver's is shared.

### V3 — Startup ordering is correct, no crash-loop *(verified cold start)*

Full `docker compose up -d` from nothing: `kafka` reported healthy in ≈11 s (so the
`start_period: 15s` + `retries: 20` budget at `:86` is ample), `kafka-init` exited 0,
`pubsub-emulator` healthy, `pubsub-init` exited 0 after
`/v1/projects/caliper-demo/topics/caliper-metrics -> 200` and
`.../subscriptions/caliper-metrics-sub -> 200`, then `otel-collector` started last.
`curl :13133` → `{"status":"Server available"}`; `docker inspect` →
`running restarts=0`. Whole sequence completed in ~7 s on warm images.

`service_completed_successfully` (not `service_started`) is the right condition given V3's
finding that the Kafka receiver aborts on a missing topic, and `restart: "no"` on both init
containers (`:106`, `:148`) is **required**, not incidental: with any restart policy the
`completed_successfully` condition could never settle. The init exit codes are handled — a
non-zero exit from either blocks the collector rather than letting it crash-loop, which is the
desired direction.

`kafka`'s healthcheck `timeout: 20s` exceeding `interval: 10s` (`:83-84`) is legal — Docker
measures the interval from probe completion — so the effective cadence is ≥10 s per probe, not
an overlap bug.

### V4 — Pipeline wiring does not lose data on restart, and a foreign message cannot wedge it *(verified)*

`group_id: caliper-otel-collector` + `initial_offset: earliest` (`collector.yaml:20-23`) is the
correct pairing: `initial_offset` applies only when the group has no committed offset, so a
restarted collector resumes from its commits, exactly as the comment claims. Confirmed live:

```
GROUP                   TOPIC         PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
caliper-otel-collector  otlp_metrics  0          26              26              0
```

One caveat worth recording: because the Kafka log dir is deliberately not persisted
(`:42-45`), the resume guarantee covers a **collector** restart only — a **broker** restart
discards the backlog regardless of committed offsets. The comments are consistent with this;
no fix needed.

Separately, I injected a deliberately malformed message into `otlp_metrics`. The receiver
logged `failed to unmarshal message {"error": "proto: MetricsData: wiretype end group for
non-group"}`, **skipped it, and kept consuming** — `restarts=0`, health still
`Server available`, and later offsets were consumed normally. So a foreign producer on the
topic degrades to log noise rather than wedging the metrics pipeline.

### V5 — No port, volume or name collisions with the pre-existing services

New host ports `29092` and `8085` do not collide with `9090`, `3000`, `4317`, `4318`, `8889`,
`13133`. New container names (`caliper-kafka`, `caliper-kafka-init`, `caliper-pubsub`,
`caliper-pubsub-init`) are distinct. No new named volumes; the only new mount is
`./pubsub/init.sh:/init.sh:ro`. `kafka` intentionally mounts nothing. The whole stack came up
and down cleanly, which exercises all of the above.

### V6 — `GHSA-w4f7-4cxr-rv3c` ignore is justified — and the comment understates the case

`.github/workflows/ci.yml:157-166`. Checked the published advisory directly. It is
**CVE-2026-43966**, CRLF injection via `cow_http_struct_hd:escape_string/2`, and it lists two
separately-ranged packages exactly as the comment states:

| package | affected | patched |
|---|---|---|
| cowboy | `< 2.16.0` | 2.16.0 |
| gun | `< 2.4.0` | 2.4.0 |

This tree resolves **cowboy 2.23.0** (`mix.lock:11`) and **gun 2.8.0** (`mix.lock:39`) — both
past their own patched version, so the ignore does not hide an un-upgraded dependency.

The comment stops one step short of the decisive fact. The defect is in **cowlib**
("This issue affects cowlib from 2.9.0"); cowboy and gun are listed only because they vendor
the dependency. This tree resolves **cowlib 2.24.0** (`mix.lock:13`) — which is exactly the
floor cowboy 2.23.0 requires (`>= 2.24.0 and < 3.0.0`) and well past gun 2.8.0's
`>= 2.22.0`. The fixed `escape_string/2` is therefore genuinely present in the compiled tree,
not merely "a version number the tool should have been happy with". **No real exposure is
hidden.** Exposure is further bounded by reachability: cowboy arrives via `plug_cowboy`
(dev/test) and gun via the optional `grpc` dep, so a library consumer who does not opt in never
loads either.

Two notes on the comment itself, neither affecting the verdict:

1. *"the newest gun on Hex is 2.9.0"* is a point-in-time assertion about registry state that I
   did not independently verify and that goes stale on gun's next release. None of the
   load-bearing facts depend on it. Consider dropping that clause and keeping the
   `grpc` pin reminder, which is the part that will actually matter.
2. `--ignore-advisory-ids` is **permanent and unconditional** — `mix_audit` has no
   "ignore only below version X" form. If cowboy or gun were ever *downgraded* under their
   patched version (a resolver shift in `test_newest_deps`, which runs `mix deps.unlock --all`,
   or a new transitive dep with a tighter bound), the audit stays green and says nothing. There
   is no `list_unused_filters` analogue to flag a stale ignore here, so the mitigation is the
   reminder comment plus `mix.lock` review. Adequate, but the reviewer should know the ignore
   does not self-expire.

### V7 — `skip_code_autolink_to` does not suppress genuine doc errors

`mix.exs:124-132`. It is an exact-string allowlist of three references
(`GRPC.Stub.call/6`, `GRPC.Telemetry.client_span/3`, `GRPC.Telemetry.server_span/5`), which is
far narrower than the sibling `skip_undefined_reference_warnings_on: ["CHANGELOG.md"]` at
`:123` (a whole-file suppression). It cannot hide a typo in any other reference, and
`mix docs --warnings-as-errors` (`ci.yml:198`) still fails on everything else. The stated
reason checks out: those functions are `@doc false` in an optional dependency, so ex_doc cannot
resolve them. Two cosmetic residuals: if `grpc` ever documents `GRPC.Stub.call/6` the
suppression silently prevents a now-resolvable link from being created, and if an arity changes
the stale reference in prose will no longer warn. Both are worth re-checking on the same
trigger as V6 (the `grpc` constraint moving) — no action now.

`assets: %{"docs/assets" => "docs/assets"}` (`:117-121`) is correct for the stated goal: ex_doc
copies the directory to that path relative to the output dir, so `doc/docs/assets/…` resolves
a bare `docs/assets/…` README link on HexDocs, and the same link resolves natively on GitHub.

---

## Note on unchanged files

- `docker/docker-compose.yml:20-21, 167-168` — `extra_hosts: host.docker.internal:host-gateway`
  on `prometheus` and `otel-collector`, pre-existing, correct for the host-side demo.
- `docker/prometheus/prometheus.yml:10-13` — `caliper_demo_pull` target reported `up == 0`
  during my run, as expected: nothing was listening on host `:9568`. Not a defect.

## Reviewer housekeeping

I started and then tore down the compose stack (`docker compose down -v`) and injected one
test message into `otlp_metrics`; nothing persists. No repository file was modified — the
`MM` entries in `git status` predate this review. All temp scripts removed.

## Pre-merge checklist

- [ ] Decide W1: `--no-deps` for the `integration` job, or split the collector.
- [ ] Decide W2: add a per-sink resource attribute, or correct
      `prometheus.yml:16-19` so it stops contradicting `collector.yaml:75-78`.
- [ ] Add `restart: unless-stopped` to `otel-collector` (W3) — not to the init containers.
- [ ] Correct the Pub/Sub half of the `depends_on` rationale at `docker-compose.yml:177-179` (S1).
- [ ] Optional: SHA-pin images (S4); add `brod`/`pubsub_grpc` to `ci.yml:343` (S6); document
      the CMake requirement for the Kafka sink (S7).
