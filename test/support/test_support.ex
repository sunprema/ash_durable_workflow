defmodule AshDurableWorkflow.TestSupport.Domain do
  @moduledoc false
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(AshDurableWorkflow.TestSupport.Order)
    resource(AshDurableWorkflow.TestSupport.OrderKeep)
    resource(AshDurableWorkflow.TestSupport.OrderDestroy)
    resource(AshDurableWorkflow.TestSupport.OrderDelayed)
    resource(AshDurableWorkflow.TestSupport.FlakyOrder)
    resource(AshDurableWorkflow.TestSupport.RoutedOrder)
  end
end

defmodule AshDurableWorkflow.TestSupport.RoutedOrder do
  @moduledoc """
  A resource whose reactor is chosen per run rather than at compile time.

  The router shape: one resource whose records each decide which workflow they
  are. `reactor :runtime` is the declaration that says so, and a run that does
  not name a reactor is an error rather than a fallback — there is nothing
  sensible to fall back to.
  """
  use Ash.Resource,
    domain: AshDurableWorkflow.TestSupport.Domain,
    data_layer: Ash.DataLayer.Ets,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor(:runtime)
    retention_policy(:keep)
    input(:start, {:attr, :start})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:start, :integer, allow_nil?: false)
  end

  actions do
    defaults([:read, :destroy, create: [:start]])
  end

  code_interface do
    define(:create, args: [:start])
  end
end

defmodule AshDurableWorkflow.TestSupport.Order do
  @moduledoc """
  A test consumer resource that declares a durable workflow.

  Uses the ETS data layer so it needs no migration; the library's checkpoint
  storage still lives in Postgres.
  """
  use Ash.Resource,
    domain: AshDurableWorkflow.TestSupport.Domain,
    data_layer: Ash.DataLayer.Ets,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor(AshDurableWorkflow.TestReactors.Linear)
    retention_policy(:clear_state)
    input(:start, {:attr, :start})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:start, :integer, allow_nil?: false)
  end

  actions do
    defaults([:read, :destroy, create: [:start]])
  end

  code_interface do
    define(:create, args: [:start])
  end
end

defmodule AshDurableWorkflow.TestSupport.FlakyOrder do
  @moduledoc """
  An Order whose reactor's :b step errors a configurable number of times
  (`fail_times`/`key` arrive as extra inputs). `:keep` retention so tests can
  inspect the final checkpoint row.
  """
  use Ash.Resource,
    domain: AshDurableWorkflow.TestSupport.Domain,
    data_layer: Ash.DataLayer.Ets,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor(AshDurableWorkflow.TestReactors.Flaky)
    retention_policy(:keep)
    input(:start, {:attr, :start})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:start, :integer, allow_nil?: false)
  end

  actions do
    defaults([:read, :destroy, create: [:start]])
  end

  code_interface do
    define(:create, args: [:start])
  end
end

defmodule AshDurableWorkflow.TestSupport.OrderKeep do
  @moduledoc "Same as Order but with `:keep` retention."
  use Ash.Resource,
    domain: AshDurableWorkflow.TestSupport.Domain,
    data_layer: Ash.DataLayer.Ets,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor(AshDurableWorkflow.TestReactors.Linear)
    retention_policy(:keep)
    input(:start, {:attr, :start})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:start, :integer, allow_nil?: false)
  end

  actions do
    defaults([:read, :destroy, create: [:start]])
  end

  code_interface do
    define(:create, args: [:start])
  end
end

defmodule AshDurableWorkflow.TestSupport.OrderDestroy do
  @moduledoc "Same as Order but with `:destroy` retention."
  use Ash.Resource,
    domain: AshDurableWorkflow.TestSupport.Domain,
    data_layer: Ash.DataLayer.Ets,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor(AshDurableWorkflow.TestReactors.Linear)
    retention_policy(:destroy)
    input(:start, {:attr, :start})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:start, :integer, allow_nil?: false)
  end

  actions do
    defaults([:read, :destroy, create: [:start]])
  end

  code_interface do
    define(:create, args: [:start])
  end
end

defmodule AshDurableWorkflow.TestSupport.OrderDelayed do
  @moduledoc "Same as Order but with deferred `:destroy` retention (after 1 hour)."
  use Ash.Resource,
    domain: AshDurableWorkflow.TestSupport.Domain,
    data_layer: Ash.DataLayer.Ets,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor(AshDurableWorkflow.TestReactors.Linear)
    retention_policy({:destroy, after: {1, :hour}})
    input(:start, {:attr, :start})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:start, :integer, allow_nil?: false)
  end

  actions do
    defaults([:read, :destroy, create: [:start]])
  end

  code_interface do
    define(:create, args: [:start])
  end
end
