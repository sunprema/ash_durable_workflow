defmodule AshDurableWorkflow.CleanupWorker do
  @moduledoc """
  Time-based retention: destroys completed workflow checkpoints older than a cutoff.

  Enqueue with `AshDurableWorkflow.CleanupWorker.schedule/1` (or wire it to an Oban
  cron plugin) passing `older_than_seconds`. Each run destroys every
  `WorkflowState` whose status is `:completed` and whose `updated_at` precedes
  `now - older_than_seconds`.
  """
  use Oban.Worker, queue: :durable_workflow, max_attempts: 3

  alias AshDurableWorkflow.Storage.WorkflowState

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"older_than_seconds" => seconds}}) do
    cutoff = DateTime.add(DateTime.utc_now(), -seconds, :second)
    {:ok, destroyed} = destroy_completed_before(cutoff)
    {:ok, %{destroyed: destroyed}}
  end

  @doc """
  Destroy completed checkpoints whose `updated_at` is before `cutoff`.

  Returns `{:ok, count_destroyed}`.
  """
  @spec destroy_completed_before(DateTime.t()) :: {:ok, non_neg_integer()}
  def destroy_completed_before(cutoff) do
    stale = WorkflowState.completed_before!(cutoff)
    Enum.each(stale, &WorkflowState.destroy_state!/1)
    {:ok, length(stale)}
  end

  @doc """
  Enqueue a cleanup job that removes checkpoints completed more than
  `older_than_seconds` ago.
  """
  @spec schedule(non_neg_integer()) :: {:ok, Oban.Job.t()} | {:error, term()}
  def schedule(older_than_seconds) do
    %{"older_than_seconds" => older_than_seconds}
    |> new()
    |> Oban.insert()
  end
end
