import Config

config :ash_durable_workflow,
  ecto_repos: [AshDurableWorkflow.Repo],
  ash_domains: [AshDurableWorkflow.Domain]

config :ash_durable_workflow, Oban,
  repo: AshDurableWorkflow.Repo,
  queues: [durable_workflow: 10]

# Ash 3: prefer the new behaviours and avoid deprecated defaults.
config :ash, :include_embedded_source_by_default?, false
config :ash, :default_page_type, :keyset
config :ash, :policies, no_filter_static_forbidden_reads?: false

import_config "#{config_env()}.exs"
