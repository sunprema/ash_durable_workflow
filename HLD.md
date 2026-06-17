# High Level Design: AshDurableWorkflow

## Component Overview

1.  **Consumer Resource:** The Ash Resource where the `durable_workflow` DSL is used.
2.  **Spark Extension:** Parses the DSL and exposes the workflow configuration; `AshDurableWorkflow.run_workflow/2` enqueues an Oban job for the consumer's record.
3.  **Storage Resource (`AshDurableWorkflow.Storage.WorkflowState`):** An isolated resource that stores the binary state blobs, mapping them back to the consumer's resource and record ID.
4.  **Persistence Middleware (`AshDurableWorkflow.Middleware`):** A `Reactor.Middleware` implementation that observes step events and checkpoints state to the Storage Resource. (Reactor has no `Reactor.Persistence` behaviour — persistence is done via middleware.)
5.  **Oban Worker Engine:** The central executor that handles the logic of "Start vs. Resume."

> **Reactor API note:** Reactor has no `Reactor.Persistence` behaviour and no `Reactor.resume/4`. Resumption is performed by calling `Reactor.run/4` again on a `:halted` reactor struct (its `run/4` guard accepts `state in [:pending, :halted]`). `Reactor.run/4` returns `{:ok, result}` | `{:ok, result, reactor}` | `{:error, any}` | `{:halted, reactor}`; the serialized `:halted` struct is the checkpoint. Middleware is attached via the reactor's `middlewares` DSL block or at runtime with `Reactor.Builder.add_middleware/2` — there is no `persistence:` option on `run/4`.

## System Architecture

```mermaid
graph TD
    A[run_workflow/2] -->|Enqueues Job| C[Oban Job Queue]
    C -->|Worker Picks Up| D[AshDurableWorkflow.Worker]
    D -->|Query Isolated Table| E[(WorkflowState Table)]
    E -->|No Checkpoint Found| F[Reactor.run module]
    E -->|Checkpoint Found| G[Reactor.run halted struct]
    F --> H{Step Executor}
    G --> H
    H -->|After Step Success| I[Runner Checkpoint]
    I -->|Update Binary Blob| E
    H -->|Fail/Crash| J[Oban Retry Logic]
    H -->|Complete| K[Retention Policy Cleanup]
```

---

### 3. REFERENCE.md

This is a reference implementation just to provide an idea. You are free to modify and implement as required.

```elixir
# Reference Implementation: AshDurableWorkflow



## 1. The Isolated Storage Resource
# This resource is managed by the library but hosted in the user's Domain.
defmodule AshDurableWorkflow.Storage.WorkflowState do
  use Ash.Resource, data_layer: AshPostgres.DataLayer

  postgres do
    table "ash_durable_workflow_states"
    # Repo is configured via Igniter during installation
  end

  attributes do
    uuid_primary_key :id
    attribute :resource, :string, allow_nil?: false
    attribute :resource_id, :uuid, allow_nil?: false
    attribute :reactor_module, :atom, allow_nil?: false
    attribute :state, :binary # The serialized Reactor struct
    attribute :status, :atom, default: :pending
  end

  actions do
    defaults [:read, :destroy]

    create :create_state do
      accept [:resource, :resource_id, :reactor_module, :state, :status]
    end

    update :checkpoint do
      accept [:state, :status]
    end
  end
end

## 2. The Spark DSL Extension
defmodule AshDurableWorkflow.DurableWorker do
  @input_entity %Spark.Dsl.Entity{
    name: :input,
    target: AshDurableWorkflow.Input,
    args: [:name, :source],
    schema: [
      name: [type: :atom, required: true],
      source: [type: :any, required: true] # {:arg, :name} or {:attr, :name}
    ]
  }

  @durable_workflow %Spark.Dsl.Section{
    name: :durable_workflow,
    schema: [
      reactor: [type: :module, required: true],
      trigger_action: [type: :atom, required: true],
      queue: [type: :atom, default: :default],
      retention_policy: [type: :atom, default: :clear_state]
    ],
    entities: [@input_entity]
  }

  # `sections` and `transformers` are options to `use`, not bare module attributes.
  use Spark.Dsl.Extension,
    sections: [@durable_workflow],
    transformers: [AshDurableWorkflow.Transformers.SetupDurableWorkflow]
end

## 3. The Persistence Middleware
#
# NOTE: Reactor's `event/3` middleware callback receives `(step_event, step, context)` —
# it does NOT receive the reactor struct, so it cannot serialize full state on its own.
# The full, resumable struct is only returned by `Reactor.run/4` as `{:halted, reactor}`.
# Two viable strategies for "checkpoint after every step":
#   (a) Drive the reactor with `max_iterations: 1` in a loop, persisting the `{:halted, t}`
#       struct returned after each iteration (full-state checkpoint, simplest to reason about).
#   (b) Use the middleware below for status/observability only, and persist the final
#       `{:halted, t}` struct when the run yields. (Phase 2 spike decides between these.)
#
# This middleware records lifecycle status; the binary-state checkpoint is written by the
# Worker engine (Section 4) from the `{:halted, reactor}` return value.
defmodule AshDurableWorkflow.Middleware do
  use Reactor.Middleware

  @impl true
  def event({:run_complete, _result}, _step, context) do
    mark_status(context, :running)
    :ok
  end

  def event(_other, _step, _context), do: :ok

  @impl true
  def complete(result, context) do
    mark_status(context, :completed)
    {:ok, result}
  end

  @impl true
  def error(_error, context) do
    mark_status(context, :failed)
    :ok
  end

  defp mark_status(%{workflow_state_id: id, workflow_domain: domain}, status) do
    AshDurableWorkflow.Storage.WorkflowState
    |> Ash.get!(id, domain: domain)
    |> Ash.Changeset.for_update(:checkpoint, %{status: status})
    |> Ash.update!(domain: domain)
  end

  defp mark_status(_context, _status), do: :ok
end

## 4. The Worker Engine (Start vs Resume)
defmodule AshDurableWorkflow.Worker do
  use Oban.Worker

  @impl Oban.Worker
  def perform(%Oban.Job{args: %{"id" => id, "resource" => res, "domain" => dom}}) do
    resource = String.to_existing_atom(res)
    domain = String.to_existing_atom(dom)

    # 1. Fetch existing state or create new
    state_record = get_state(resource, id, domain)

    # 2. Prepare inputs and context
    inputs = resolve_inputs(resource, id)
    context = %{
      workflow_state_id: state_record.id,
      workflow_domain: domain
    }

    # 3. Build the reactor: fresh from the module, or the deserialized :halted struct.
    #    Resumption is NOT a separate function — it's `Reactor.run/4` on a :halted struct.
    #    Attach the persistence middleware via the builder (there is no `persistence:` option).
    reactor =
      case state_record.state do
        nil -> state_record.reactor_module
        binary -> :erlang.binary_to_term(binary)
      end
      |> ensure_reactor_struct()
      |> Reactor.Builder.add_middleware!(AshDurableWorkflow.Middleware)

    # 4. Run. On {:halted, t} persist the struct and let Oban retry resume from it.
    case Reactor.run(reactor, inputs, context) do
      {:ok, result} ->
        handle_completion(state_record, result)
        :ok

      {:halted, halted_reactor} ->
        checkpoint_binary(state_record, halted_reactor)
        {:snooze, 0}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # A reactor module must be turned into a struct before `add_middleware!/2`.
  defp ensure_reactor_struct(reactor) when is_atom(reactor), do: reactor.reactor()
  defp ensure_reactor_struct(%Reactor{} = reactor), do: reactor
end
```
