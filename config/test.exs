import Config

config :ash_durable_workflow, AshDurableWorkflow.Repo,
  username: System.get_env("POSTGRES_USER", "postgres"),
  password: System.get_env("POSTGRES_PASSWORD", "postgres"),
  hostname: System.get_env("POSTGRES_HOST", "localhost"),
  database: "ash_durable_workflow_test#{System.get_env("MIX_TEST_PARTITION")}",
  pool: Ecto.Adapters.SQL.Sandbox,
  pool_size: System.schedulers_online() * 2

# Don't poll/run jobs automatically in tests; we drive the worker explicitly.
config :ash_durable_workflow, Oban, testing: :manual, queues: false, plugins: false

config :logger, level: :warning

# Surface Ash errors in full during tests.
config :ash, :disable_async?, true
