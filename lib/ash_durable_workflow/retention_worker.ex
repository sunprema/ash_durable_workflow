defmodule AshDurableWorkflow.RetentionWorker do
  @moduledoc """
  Applies a deferred retention action to a single checkpoint.

  Enqueued by `AshDurableWorkflow.Worker` (with Oban's `schedule_in`) when a
  resource's `retention_policy` is the deferred form, e.g.
  `{:destroy, after: {24, :hour}}`. When the job fires it applies the action
  (`:clear_state` or `:destroy`) to the specific `WorkflowState` row.

  If the row no longer exists (the workflow was re-run, or already cleaned up),
  the job is a no-op.
  """
  use Oban.Worker, queue: :durable_workflow, max_attempts: 3

  alias AshDurableWorkflow.Storage.WorkflowState

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"workflow_state_id" => id, "action" => action}}) do
    case Ash.get(WorkflowState, id) do
      {:ok, workflow_state} ->
        apply_action(workflow_state, action)
        :ok

      {:error, _not_found} ->
        :ok
    end
  end

  defp apply_action(workflow_state, "clear_state"), do: WorkflowState.clear_state!(workflow_state)
  defp apply_action(workflow_state, "destroy"), do: WorkflowState.destroy_state!(workflow_state)
end
