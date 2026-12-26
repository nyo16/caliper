#!/bin/sh
# Provisions the Pub/Sub emulator with the topic Caliper's Pub/Sub sink pushes
# to and the subscription the collector pulls from. The emulator keeps all of
# its state in memory, so this has to run on every `docker compose up` rather
# than once at image build time.
#
# The emulator speaks the real Pub/Sub REST API, so plain curl is enough and we
# avoid dragging the whole gcloud SDK in just to issue two calls. ALREADY_EXISTS
# (409) is treated as success so re-running `up` against a still-live emulator
# is a no-op instead of a failure that blocks the collector from starting.
set -eu

HOST="${PUBSUB_EMULATOR_HOST:-pubsub-emulator:8085}"
PROJECT="${PUBSUB_PROJECT_ID:-caliper-demo}"
TOPIC="${PUBSUB_TOPIC:-caliper-metrics}"
SUBSCRIPTION="${PUBSUB_SUBSCRIPTION:-caliper-metrics-sub}"

put() {
  path="$1"
  body="$2"
  code=$(curl -s -o /tmp/out -w '%{http_code}' -X PUT \
    -H 'Content-Type: application/json' \
    -d "$body" \
    "http://${HOST}${path}")
  case "$code" in
    200|409) echo "${path} -> ${code}" ;;
    *) echo "${path} -> ${code}"; cat /tmp/out; exit 1 ;;
  esac
}

put "/v1/projects/${PROJECT}/topics/${TOPIC}" '{}'
put "/v1/projects/${PROJECT}/subscriptions/${SUBSCRIPTION}" \
  "{\"topic\":\"projects/${PROJECT}/topics/${TOPIC}\",\"ackDeadlineSeconds\":30}"

echo "pubsub emulator ready: projects/${PROJECT}/topics/${TOPIC} -> ${SUBSCRIPTION}"
