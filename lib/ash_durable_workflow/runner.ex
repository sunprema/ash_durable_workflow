defmodule AshDurableWorkflow.Runner do
  @moduledoc """
  Drives a Reactor durably, checkpointing after each step.

  The engine runs the Reactor one iteration at a time
  (`Reactor.run(..., max_iterations: 1, async?: false)`). After every iteration
  the executor returns `{:halted, reactor}`; we serialize that struct into the
  workflow's `WorkflowState` row before continuing. If the running process
  crashes, the last persisted checkpoint lets a later run resume from exactly
  where it left off — each step having executed at most once.

  A step *error* also leaves the checkpoint resumable: the runner returns
  `{:error, reason, workflow_state}` without touching the status, so the Oban
  retry resumes from the last checkpoint. Marking a workflow `:failed` is the
  `AshDurableWorkflow.Worker`'s responsibility, on the final Oban attempt only.

  Synchronous execution (`async?: false`) is required: there must be no in-flight
  async tasks at a checkpoint boundary, since tasks cannot be serialized.
  """
  alias AshDurableWorkflow.Storage.WorkflowState

  @type result :: {:ok, term(), WorkflowState.t()} | {:error, term(), WorkflowState.t()}

  @doc """
  Run (or resume) the workflow tracked by `workflow_state`.

  If the record already carries a serialized `state`, execution resumes from that
  checkpoint; otherwise it starts fresh from `reactor_module`. Returns the final
  result together with the updated `WorkflowState`.
  """
  @spec run(WorkflowState.t(), module(), map(), map()) :: result()
  def run(%WorkflowState{} = workflow_state, reactor_module, inputs \\ %{}, context \\ %{}) do
    reactor = initial_reactor(workflow_state, reactor_module)
    loop(workflow_state, reactor, inputs, context)
  end

  # Fresh start: hand Reactor the module. Resume: deserialize the halted struct.
  defp initial_reactor(%WorkflowState{state: nil}, reactor_module), do: reactor_module
  defp initial_reactor(%WorkflowState{state: binary}, _module), do: :erlang.binary_to_term(binary)

  defp loop(workflow_state, reactor, inputs, context) do
    case Reactor.run(reactor, inputs, context, max_iterations: 1, async?: false) do
      {:ok, result} ->
        {:ok, result, mark(workflow_state, :completed)}

      {:halted, halted} ->
        # Persist the checkpoint, then continue in-memory with the same struct.
        workflow_state = checkpoint(workflow_state, halted)
        loop(workflow_state, halted, inputs, context)

      {:error, reason} ->
        # Leave the row at its last persisted status (:pending before the first
        # checkpoint, :halted after) so a retried job resumes it instead of
        # restarting from step 1. Whether the workflow is terminally failed is
        # the Worker's call — only it knows the Oban attempt count.
        {:error, reason, workflow_state}
    end
  end

  defp checkpoint(workflow_state, halted_reactor) do
    WorkflowState.checkpoint!(workflow_state, %{
      state: :erlang.term_to_binary(halted_reactor),
      status: :halted
    })
  end

  defp mark(workflow_state, status) do
    WorkflowState.checkpoint!(workflow_state, %{status: status})
  end
end
