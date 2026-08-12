defmodule AshDurableWorkflow.Storage.WorkflowState do
  @moduledoc """
  Isolated storage for durable workflow checkpoints.

  Each row maps a consumer resource + record id to the serialized Reactor struct
  (`:erlang.term_to_binary/1`) representing the last successful checkpoint, plus a
  lifecycle `status`. Lives in the library-managed `ash_durable_workflow_states`
  table so consumer domain tables stay pure.
  """
  use Ash.Resource,
    domain: AshDurableWorkflow.Domain,
    data_layer: AshPostgres.DataLayer

  @statuses [:pending, :running, :halted, :completed, :failed]

  # Host applications point the storage at their own repo via:
  #   config :ash_durable_workflow, :repo, MyApp.Repo
  # Defaults to the library's self-contained repo for development/testing.
  @repo Application.compile_env(:ash_durable_workflow, :repo, AshDurableWorkflow.Repo)

  postgres do
    table("ash_durable_workflow_states")
    repo(@repo)

    custom_indexes do
      index([:resource, :resource_id])
    end
  end

  attributes do
    uuid_primary_key(:id)

    attribute(:resource, :string, allow_nil?: false)
    attribute(:resource_id, :uuid, allow_nil?: false)
    attribute(:reactor_module, :atom, allow_nil?: false)

    # Serialized Reactor struct (the checkpoint). Nilified by the :clear_state
    # retention policy once a workflow completes.
    attribute(:state, :binary)

    attribute :status, :atom do
      allow_nil?(false)
      default(:pending)
      constraints(one_of: @statuses)
    end

    create_timestamp(:inserted_at)
    update_timestamp(:updated_at)
  end

  actions do
    defaults([:read, :destroy])

    create :create_state do
      accept([:resource, :resource_id, :reactor_module, :state, :status])
    end

    update :checkpoint do
      accept([:state, :status])
    end

    update :clear_state do
      change(set_attribute(:state, nil))
    end

    # Time-based retention: read completed checkpoints older than a cutoff so a
    # cleanup job can destroy them.
    read :completed_before do
      argument(:cutoff, :utc_datetime_usec, allow_nil?: false)
      filter(expr(status == :completed and updated_at < ^arg(:cutoff)))
    end
  end

  code_interface do
    define(:create_state, args: [:resource, :resource_id, :reactor_module])
    define(:checkpoint)
    define(:clear_state)
    define(:read_states, action: :read)
    define(:completed_before, args: [:cutoff])
    define(:destroy_state, action: :destroy)
  end

  def statuses, do: @statuses
end
