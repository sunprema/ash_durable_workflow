defmodule AshDurableWorkflow.Domain do
  @moduledoc """
  The library-managed Ash domain that hosts the isolated workflow-state storage.

  Kept separate from any consumer domain so that workflow checkpoints live in a
  dedicated table without polluting consumer domain tables.
  """
  use Ash.Domain, otp_app: :ash_durable_workflow

  resources do
    resource(AshDurableWorkflow.Storage.WorkflowState)
  end
end
