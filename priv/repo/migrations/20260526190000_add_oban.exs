defmodule AshDurableWorkflow.Repo.Migrations.AddOban do
  @moduledoc "Installs the Oban jobs table and supporting objects."
  use Ecto.Migration

  def up, do: Oban.Migration.up(version: 14)

  # Keep the oban_peers/notifications objects; only roll back the jobs schema.
  def down, do: Oban.Migration.down(version: 1)
end
