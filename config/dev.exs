import Config

config :ash_durable_workflow, AshDurableWorkflow.Repo,
  username: System.get_env("POSTGRES_USER", "postgres"),
  password: System.get_env("POSTGRES_PASSWORD", "postgres"),
  hostname: System.get_env("POSTGRES_HOST", "localhost"),
  database: "ash_durable_workflow_dev",
  pool_size: 10
