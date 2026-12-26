# Security Review: Caliper `v0.4.0..HEAD` (push sinks, transports, new integrations, docker stack)

Scope: `lib/caliper/sink/{push,transport,kafka,pubsub,otlp}.ex`,
`lib/caliper/integrations/{brod,grpc,pubsub_grpc}.ex`, `docker/*`,
`examples/demo/config/config.exs`. Read-only review; nothing edited.

**Executive summary.** Credential handling in the new sinks is deliberate and
mostly right: OTLP headers never reach a log line or a fault signature,
`brod`'s `:client_config` is never inspected on the hot path, and
`PubsubGrpc.Error.details` is genuinely never read — and is additionally
protected upstream by `@derive {Inspect, only: [...]}`. Every new tag is bounded
either by an explicit `values:` domain or by `:max_series`, and over-cap writes
fold into a single overflow series rather than growing, so none of the new
labels is a cardinality DoS vector. Two real issues: **the OTLP endpoint URL is
logged verbatim**, which discloses any credential embedded in the URL; and **the
docker stack publishes every port on all host interfaces**, handing anyone on
the same LAN anonymous Grafana Admin and an unauthenticated Prometheus
write/reload surface. No SQL, no deserialization, no `String.to_atom` on
external input, no `raw/1`, no hardcoded secrets anywhere in the diff.

| Severity | Count |
| --- | --- |
| BLOCKER | 0 |
| WARNING | 2 |
| SUGGESTION | 3 |

---

## WARNING — OTLP endpoint URL is logged verbatim, leaking in-URL credentials

**Location:** `lib/caliper/sink/otlp.ex:114`, `:146`, `:150` →
`lib/caliper/sink/push.ex:308`, `:321`, `:335`

`Transport.target/1` returns `state.url` unmodified, and both failure
constructors embed `state.url` directly:

```elixir
def target(%{url: url}), do: url                                 # otlp.ex:114
"HTTP #{status} from #{state.url}: …"                            # otlp.ex:146
"#{state.url} unreachable: #{inspect(reason)}"                   # otlp.ex:150
```

`Push.report/2` then writes that string with `Logger.warning` on the first
failure (`push.ex:335`), again every 5 minutes while it persists
(`push.ex:321`), and puts `target(state)` into the recovery line
(`push.ex:308`).

The URL comes from `:endpoint`, `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or
`OTEL_EXPORTER_OTLP_ENDPOINT` (`otlp.ex:193-206`) with no sanitisation. Those
sources routinely carry credentials in the URL itself:

* **userinfo** — `https://123456:glc_eyJvIjoi…@otlp-gateway-prod-us-east-0.grafana.net/otlp/v1/metrics`
  is the shape several OTLP SaaS vendors document, and `:httpc` accepts it
  (`otlp.ex:121` charlist-ifies the URL and passes it straight through);
* **query string** — `…/v1/metrics?api-key=…` for vendors that take a key that
  way.

Failure mode: a collector down for an hour writes the bearer/basic credential
into the application log ~12 times, plus once more on recovery. Logs are
typically shipped to a system with wider read access than config or env — and
`OTEL_EXPORTER_OTLP_HEADERS` (`otlp.ex:208-226`), the channel the code *does*
protect, is bypassed entirely by this path.

This is the highest-value fix in the review and is local:

```elixir
defp redact(url) do
  uri = URI.parse(url)
  URI.to_string(%{uri | userinfo: nil, query: nil})
end

def target(%{url: url}), do: redact(url)
```

storing both forms in the transport state (`url` for the request at
`otlp.ex:121`, the redacted one for `target/1` and the two messages) so the
redaction is paid once at init rather than per failure. OWASP A09:2021
(Security Logging Failures) / CWE-532.

The surrounding code is otherwise careful; the leak exists only because the URL
is simultaneously the identity of the target (which the fault message must name)
and a potential secret carrier.

## WARNING — docker stack publishes every port on all host interfaces

**Location:** `docker/docker-compose.yml:16`, `:50`, `:128`, `:161-164`, `:189`

Every mapping is the bare `"PORT:PORT"` form, which Docker publishes on
`0.0.0.0`, not `127.0.0.1`. Per the brief I am *not* reporting "the emulator has
no auth" — but combined with the service configuration in the same file, on any
shared network (office, conference, café, a cloud VM with a public IP) this
hands every peer:

* `:189` + `:191-194` — Grafana with `GF_SECURITY_ADMIN_PASSWORD: admin`,
  `GF_AUTH_ANONYMOUS_ENABLED: "true"` and `GF_AUTH_ANONYMOUS_ORG_ROLE: Admin`,
  i.e. unauthenticated admin: datasource creation, and — because the provisioned
  datasource uses `access: proxy`
  (`docker/grafana/provisioning/datasources/datasources.yml:7`) — a request
  proxy into the docker network.
* `:16` + `:11-14` — Prometheus with `--web.enable-lifecycle` (anyone can
  `POST /-/reload`), `--web.enable-remote-write-receiver` and
  `--web.enable-otlp-receiver`. Both receivers are unauthenticated writes: a LAN
  peer can forge or drown the very series this project exists to produce, or
  fill the `prometheus-data` volume.
* `:128` — the Pub/Sub emulator, which also binds `0.0.0.0:8085` *inside* the
  container (`:125`), so a peer can publish messages the collector will ingest
  into the same pipeline as Caliper's own exports.
* `:161-164` — the collector's OTLP ingress and its `8889` exposition.

Fix is mechanical and changes nothing about the dev workflow:
`"127.0.0.1:9090:9090"` and so on for all five services. The in-container
`0.0.0.0` binds (`collector.yaml:5`, `:7`, `:64`, compose `:125`) are correct and
should stay — they are what makes the service reachable from a sibling
container.

## SUGGESTION — the dev-only auth posture is not labelled as such

**Location:** `docker/docker-compose.yml:191-194`, `docker/otel/collector.yaml:36`,
`:58-60`

`GF_SECURITY_ADMIN_PASSWORD: admin` plus anonymous-Admin, and the collector's
`insecure: true` / `tls: insecure: true`, are correct for this stack and wrong
everywhere else — and they are exactly the lines that get copied into a staging
compose file. The Kafka and Pub/Sub sections carry long comments explaining why
they are shaped as they are; these carry none. A `# dev only — never outside
localhost` on each would make the copy-paste visibly wrong. Not a vulnerability
in this repo.

## SUGGESTION — `brod` `topic` is the one genuinely unbounded new label

**Location:** `lib/caliper/integrations/brod.ex:97`; doc claim in the moduledoc's
`## Partition collapses by default`

`tag(:topic)` carries no `values:` domain, so the domain is dynamic and the only
bound is `max_series: 500` (`brod.ex:80`). The moduledoc states "`topic` is
bounded by the application", which holds for the usual static-topic deployment
but not for the per-tenant/per-customer topic naming some systems use; there the
series count tracks tenant count and `:max_series` is the real bound rather than
a backstop. Worth one clause saying so, in the same spirit as the `partition`
explanation immediately below it.

Not a DoS finding: over-cap writes fold into a single overflow series
(`lib/caliper/store.ex:131`, `:140-148`, `Caliper.overflow_value()`), so memory
is bounded by `:max_series` regardless of how many distinct topic strings
arrive.

## SUGGESTION — `init.sh` interpolates into a JSON literal without escaping

**Location:** `docker/pubsub/init.sh:29-30`

`${PROJECT}` and `${TOPIC}` go into a JSON string literal unescaped, so a value
containing `"` or `\` yields malformed JSON and a confusing 400 instead of a
clear error. Both default to constants and are overridable only by whoever runs
the stack, so this is robustness, not a security boundary.

**No shell-injection or unquoted-variable issue in the script otherwise**:
`set -eu` at `:11`, every expansion quoted (`-d "$body"`,
`"http://${HOST}${path}"`, `"$code"`, `path="$1"`), no `eval`, no unquoted glob,
no word-splitting opportunity, and no pipe that would need `pipefail`. A `curl`
failure propagates through the `code=$(…)` assignment under `set -e`.

---

## Credential-in-log paths checked and clean

Answers to the specific questions, with evidence, so the checks are not repeated
later.

### `brod` `:client_config` (SASL/SSL) in a log line

`kafka.ex:228` does `"could not start client: #{inspect(reason)}"` on a
non-`already_started` error from `:brod.start_client/3`. That reason *can*
structurally contain the config:
`brod_supervisor3:handle_start_child/2` returns `{error, {What, Child}}`
(`deps/brod/src/brod_supervisor3.erl:841`), where `Child` is the `#child{}`
record whose `mfargs` is `{brod_client, start_link, [Endpoints, ClientId, Config]}`
— the whole client config, `:client_config` included.

Two things make this a non-finding in practice:

1. `brod_sup:client_spec/3` passes the config through
   `brod_utils:init_sasl_opt/1`, which replaces a `{Mechanism, User, Pass}` SASL
   tuple with `{Mechanism, User, fun() -> Pass end}` — explicitly "to avoid the
   plain text being dumped to crash logs"
   (`deps/brod/src/brod_utils.erl:406-414`). A closure inspects as
   `#Function<…>`.
2. `brod_client:init/1` unconditionally returns `{ok, …, {continue, init}}`
   (`deps/brod/src/brod_client.erl:356-365`) — all connection work is in
   `handle_continue/2` — so `start_link` does not fail for an unreachable
   broker, and the `{error, {What, Child}}` branch is close to unreachable (only
   an `ets:new/2` name clash reaches it).

What brod's closure trick does *not* cover, should that branch ever be reached:
the SASL **username**, `ssl: [password: …]` for an encrypted private key, and
`sasl: {callback, Mod, Args}` (`init_sasl_opt/1` matches
`Mechanism =/= callback`, so `Args` stays plaintext). Cheap hardening, and
consistent with how the rest of this module classifies errors: log `class(reason)`
rather than `inspect(reason)` at `kafka.ex:228`. Recorded as a note rather than a
finding because of the reachability argument above — what would settle it is
confirming no brod version in the `~> 4.0` range returns `{error, _}` from
`brod_client:start_link/3`; 4.x as vendored does not.

### `brod` produce errors

`kafka.ex:181` inspects a produce reason, `:189` an exit reason. Neither can
carry the payload: `brod_producer:produce_cb/4` delivers the batch with a bare
`Pid ! {produce, …}` plus a monitor (`deps/brod/src/brod_producer.erl:235-245`),
not a `gen_server:call`, so a dead producer cannot yield a
`{:noproc, {:gen_server, :call, [_, {…, Value}]}}` reason. The only
`gen_server:call` on the path is `brod_client:get_producer/3`, whose args are
client id, topic and partition. The comment at `kafka.ex:183-186` is accurate.

### Pub/Sub `Error.details`

`pubsub.ex:153-159`. `signature/1` reads only `:code` and `:grpc_status`;
`describe/1` reads `:message`, otherwise `inspect(error)`. The `inspect`
fallback is the only route by which `details` could have escaped, and it cannot:
`deps/pubsub_grpc/lib/pubsub_grpc/error.ex` carries
`@derive {Inspect, only: [:code, :message, :grpc_status]}`. The claim in the
comment at `pubsub.ex:147-152` is therefore correct, and the fallback is also
safe for the other shapes it can receive (`%GRPC.RPCError{}`, bare atoms).

### `target/1` strings

`kafka.ex:166` is `inspect(client_id_atom)/topic`; `pubsub.ex:125` is
`project_id/topic`. Neither is a secret — the project id is cloud-identifying
but already appears in config, in the Pub/Sub message attributes and in every
GCP error. Only `otlp.ex:114` is a problem (finding above).

### `Push.report/2` itself

`push.ex:303-340`. It logs `state.label` (a literal — `"Kafka"`, `"PubSub"`,
`"OTLP"`), the transport's `message`, a count and elapsed seconds. It adds
nothing of its own, so every leak risk lives in the message the transport
constructs. `push.ex:114`'s `"could not connect: #{inspect(reason)}"` is
currently unreachable: all three transports return a `String.t()` from `init/1`'s
error path, which `describe/1` passes through unchanged at `push.ex:113`.

## Credential/user-data leakage into Prometheus labels: clean

Label values are effectively permanent and exportable, so every tag extractor in
the three new integrations was checked individually.

* **`integrations/pubsub_grpc.ex`** — `topic`/`subscription` come from
  caller-supplied, pre-validation metadata, and `id_extractor/2`
  (`:267-279`) folds anything outside the operator's declared allow-list to
  `"__other__"`; with no declaration the extractor is `fn _metadata -> "all" end`
  and reads no metadata at all (`:267`). `operation` and `error_code` are closed
  atom sets (`:134-151`, `:286-300`); `error_code/1` folds an unrecognised code
  to `:unknown` rather than passing it through. `project_id` is deliberately not
  a label. `details` never reaches a label — confirmed above. **Clean.**
* **`integrations/grpc.ex`** — `service` (`:315-318`) and `method` (`:322-325`)
  read `metadata.stream.service_name/method_name`, which `GRPC.Stub` fills from
  the compiled protos. `status/1` maps through a fixed 17-entry table with an
  `"unknown"` fold, so a code outside 0..16 cannot mint a label value.
  `adapter`, `grpc_type`, `failure_stage`, `failure_reason`, `stage`, `result`,
  `kind` all carry `values:` domains. Critically, the DNS **`target`** and the
  connection `name`/`transport_ref` are *not* tags — the resolve metrics
  (`:285-305`) carry no labels at all — and `request`/`headers` are excluded with
  the reason stated in the moduledoc's `## What is deliberately not a label`
  ("`request` is the caller's protobuf struct and `headers` can carry
  credentials"). That is the right call: `target` is the one value on those
  events an attacker-influenced hostname could reach. **Clean.**
* **`integrations/brod.ex`** — `brod`'s single event carries only
  `topic`/`partition`/`count`/`bytes`; no credential path exists. `partition`
  (`:98`) is pinned to `"all"` unless `partition_tag: true`. `topic` (`:97`) is
  the dynamic one — see the suggestion above.

The one caller-supplied value that leaves the process unredacted is the Pub/Sub
sink's `:attributes` (`sink/pubsub.ex:176-186`), `to_string`'d into Pub/Sub
*message* attributes — not labels, not logs. That is the documented purpose of
the option (subscription filters) and the operator chooses the content.

## Cardinality as a DoS vector: bounded by design

`topic`, `subscription`, `service`, `method`, `partition` and the gRPC `target`
were the specific concerns:

* `subscription`/`topic` (Pub/Sub) — allow-listed, folds to `"__other__"`.
* `partition` — single-valued `"all"` by default; `:dynamic` only when the
  operator opts in, and then bounded by the broker's partition count.
* `service`/`method` — sourced from compiled protos, i.e. bounded by code.
* gRPC `target` — never a label.
* `topic` (Kafka/brod) — dynamic, bounded only by `:max_series`.

In every case the backstop holds: `Caliper.Store` enforces `:max_series` and
routes an over-cap write into one trailing overflow series
(`lib/caliper/store.ex:131`, `:140-148`, `:192`) rather than allocating a new
slab cell, so series count is capped at `max_series + 1` per metric no matter
what strings arrive. Defaults in the new integrations are 500 (`brod.ex:80`,
`pubsub_grpc.ex:140`) and 1_000 (`grpc.ex:138`), all below the library default of
10_000 (`metric.ex:78`). **No DoS finding.**

## Checked and clean, one line

SQL/`fragment` interpolation, `String.to_atom` on external input, `raw/1`,
`binary_to_term`, path traversal, hardcoded secrets: none in the reviewed diff.
`Module.concat/2` at `push.ex:43-44` builds atoms from module names already in
the supervision tree at boot, not from input, and says so. The Pub/Sub sink adds
no credential handling of its own — auth is entirely `pubsub_grpc`/Goth
(`sink/pubsub.ex:24-30`), which is the right division and halves the surface.
`examples/demo/config/config.exs` contains only an emulator host and port.
`Caliper.Grafana.Client` (pre-existing, unchanged) returns
`{:error, {:grafana_error, status, body}}` and `{:error, {:request_failed, reason}}`
without headers, so its bearer token is not in its error terms either.

## Tools to run manually (this agent has no Bash access)

* `mix sobelow --exit medium`
* `mix deps.audit`
* `mix hex.audit`
