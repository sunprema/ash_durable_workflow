defmodule AshDurableWorkflow.Repo do
  @moduledoc """
  The Ecto/AshPostgres repo used by the library's isolated storage.

  In a host application this is typically replaced (via the Igniter installer)
  with the consumer's own repo. It is provided here so the library is
  self-contained and testable.
  """
  use AshPostgres.Repo, otp_app: :ash_durable_workflow

  @impl true
  def installed_extensions do
    # Required for `uuid_primary_key` defaults.
    ["ash-functions", "uuid-ossp", "citext"]
  end

  @impl true
  def min_pg_version do
    %Version{major: 13, minor: 0, patch: 0}
  end
end
