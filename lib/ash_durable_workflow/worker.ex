defmodule AshDurableWorkflow.Worker do
  @moduledoc """
  The Oban worker that executes durable workflows.

  Given a resource + record id, it loads the `durable_workflow` configuration,
  resolves the Reactor inputs from the record, finds or creates a
  `AshDurableWorkflow.Storage.WorkflowState`, and runs the workflow via
  `AshDurableWorkflow.Runner`.

  Durability comes from the interplay with Oban: the Runner checkpoints after
  every step, so if this worker process crashes, Oban's retry re-invokes
  `perform/1`, which finds the existing `:halted` checkpoint and resumes from it
  rather than restarting. On success the resource's `retention_policy` is applied.

  Step *errors* follow the same contract: the checkpoint stays resumable
  (`:pending`/`:halted`) across retries, and the workflow is marked `:failed`
  only when the final Oban attempt errors — `:failed` is terminal.
  """
  use Oban.Worker, queue: :durable_workflow, max_attempts: 3

  alias AshDurableWorkflow.{Info, Runner}
  alias AshDurableWorkflow.Storage.WorkflowState

  require Ash.Query

  @impl Oban.Worker
  def perform(%Oban.Job{args: args, attempt: attempt, max_attempts: max_attempts}) do
    resource = String.to_existing_atom(args["resource"])
    record_id = args["resource_id"]
    extra_inputs = atomize_keys(args["inputs"] || %{})

    with {:ok, reactor} <- resolve_reactor(resource, args["reactor"]) do
      perform(resource, record_id, reactor, extra_inputs, attempt, max_attempts)
    end
  end

  # The job's reactor wins over the resource's, which is what lets one resource
  # route each of its records to a different workflow. It travels in the job
  # args rather than being re-derived on each attempt, so an Oban retry resumes
  # the workflow that started rather than whatever routing would decide now —
  # routes are content and can change between the first attempt and the fourth.
  #
  # `to_existing_atom` on the way back, because job args are data and data must
  # not be able to intern atoms. A module this node has never loaded is a
  # deployment problem, not a name to invent.
  defp resolve_reactor(resource, nil) do
    case Info.reactor(resource) do
      :runtime ->
        {:error,
         "#{inspect(resource)} declares `reactor :runtime`, so a run has to name one: " <>
           "`run_workflow(record, inputs, reactor: MyApp.SomeReactor)`."}

      reactor ->
        {:ok, reactor}
    end
  end

  defp resolve_reactor(_resource, name) when is_binary(name) do
    {:ok, String.to_existing_atom(name)}
  rescue
    ArgumentError ->
      {:error,
       "the job names the reactor #{inspect(name)}, which this node has never loaded. " <>
         "It was renamed or removed after the job was enqueued, or this node is running " <>
         "a different deployment."}
  end

  defp perform(resource, record_id, reactor, extra_inputs, attempt, max_attempts) do
    record = Ash.get!(resource, record_id)
    inputs = Map.merge(resolve_inputs(record, Info.inputs(resource)), extra_inputs)

    workflow_state = find_or_create_state(resource, record_id, reactor)

    # The run's identity, made visible to the reactor it executes. Middlewares
    # (an execution ledger, tracing) need to know *which run* an event belongs
    # to and which attempt this is; without it, observability has to be
    # reconstructed from checkpoints — which are a recovery mechanism, not a
    # record, and may be cleared by retention.
    context = %{
      durable_workflow: %{
        state_id: workflow_state.id,
        resource: Atom.to_string(resource),
        resource_id: record_id,
        attempt: attempt,
        max_attempts: max_attempts
      }
    }

    case Runner.run(workflow_state, reactor, inputs, context) do
      {:ok, result, workflow_state} ->
        apply_retention(workflow_state, Info.retention(resource))
        {:ok, result}

      {:error, reason, workflow_state} ->
        # The checkpoint is still resumable; only the last attempt is terminal.
        if attempt >= max_attempts do
          WorkflowState.checkpoint!(workflow_state, %{status: :failed})
        end

        {:error, reason}
    end
  end

  defp resolve_inputs(record, inputs) do
    Map.new(inputs, fn %AshDurableWorkflow.Dsl.Input{name: name, source: source} ->
      {name, resolve_source(record, source)}
    end)
  end

  defp resolve_source(record, {:attr, field}), do: Map.fetch!(record, field)
  defp resolve_source(_record, {:value, value}), do: value

  # Resume an in-flight checkpoint if one exists, otherwise start fresh.
  defp find_or_create_state(resource, record_id, reactor) do
    resource_name = Atom.to_string(resource)

    existing =
      WorkflowState
      |> Ash.Query.filter(
        resource == ^resource_name and resource_id == ^record_id and
          status in [:pending, :halted]
      )
      |> Ash.Query.sort(inserted_at: :desc)
      |> Ash.Query.limit(1)
      |> Ash.read!()
      |> List.first()

    existing || WorkflowState.create_state!(resource_name, record_id, reactor)
  end

  # Immediate retention (no `after:` delay).
  defp apply_retention(workflow_state, {:keep, nil}), do: workflow_state

  defp apply_retention(workflow_state, {:clear_state, nil}),
    do: WorkflowState.clear_state!(workflow_state)

  defp apply_retention(workflow_state, {:destroy, nil}),
    do: WorkflowState.destroy_state!(workflow_state)

  # Deferred retention: schedule the action for later via Oban's `schedule_in`.
  defp apply_retention(workflow_state, {action, schedule_in}) do
    %{"workflow_state_id" => workflow_state.id, "action" => Atom.to_string(action)}
    |> AshDurableWorkflow.RetentionWorker.new(schedule_in: schedule_in)
    |> Oban.insert!()

    workflow_state
  end

  defp atomize_keys(map) do
    Map.new(map, fn {key, value} -> {String.to_existing_atom(key), value} end)
  end
end
