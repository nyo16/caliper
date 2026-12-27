# `:clickhouse` is excluded separately from `:integration` because it needs a
# different backend: the collector tests want an OTLP endpoint, these want a
# database with a schema already applied. Keeping the tags apart lets CI run
# each against only what it needs, so one backend failing to start cannot
# redden the other's check.
ExUnit.start(exclude: [:integration, :clickhouse])
