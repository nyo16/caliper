import Config

# The Pub/Sub emulator, which `pubsub_grpc` selects on its own config key
# rather than the `PUBSUB_EMULATOR_HOST` variable the Google client libraries
# read. The collector in `docker/` uses the env var; this is the host-side
# half of the same thing.
config :pubsub_grpc,
  emulator: [host: System.get_env("PUBSUB_HOST", "localhost"), port: 8085]
