defmodule AshDurableWorkflowTest do
  use ExUnit.Case

  test "library domain registers the storage resource" do
    assert AshDurableWorkflow.Storage.WorkflowState in Ash.Domain.Info.resources(
             AshDurableWorkflow.Domain
           )
  end
end
