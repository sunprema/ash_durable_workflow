defmodule AshDurableWorkflow.Dsl.Input do
  @moduledoc """
  An entity describing how to derive one Reactor input for a durable workflow.

  `source` is one of:

    * `{:attr, :field}` — read the value from the triggering record's attribute.
    * `{:value, term}` — a static literal value.

  Inputs supplied explicitly at enqueue time (`AshDurableWorkflow.run_workflow/2`)
  are merged over these and take precedence.
  """
  defstruct [:name, :source, __spark_metadata__: nil]

  @type t :: %__MODULE__{name: atom(), source: {:attr, atom()} | {:value, term()}}
end
