defmodule AshDurableWorkflow.Info do
  @moduledoc """
  Introspection for the `durable_workflow` DSL section.
  """
  alias Spark.Dsl.Extension

  @spec reactor(Spark.Dsl.t() | Ash.Resource.t()) :: module() | nil
  def reactor(resource), do: Extension.get_opt(resource, [:durable_workflow], :reactor, nil)

  @spec queue(Spark.Dsl.t() | Ash.Resource.t()) :: atom()
  def queue(resource),
    do: Extension.get_opt(resource, [:durable_workflow], :queue, :durable_workflow)

  @typedoc "A retention action paired with an optional Oban `schedule_in` delay."
  @type retention :: {:keep | :clear_state | :destroy, schedule_in :: term() | nil}

  @doc "The raw `retention_policy` value as written in the DSL."
  @spec retention_policy(Spark.Dsl.t() | Ash.Resource.t()) ::
          :keep | :clear_state | :destroy | {atom(), keyword()}
  def retention_policy(resource),
    do: Extension.get_opt(resource, [:durable_workflow], :retention_policy, :clear_state)

  @doc """
  The retention policy normalized to `{action, schedule_in | nil}`.

  `nil` means apply immediately on completion; a non-nil `schedule_in` (Oban's
  convention) means defer the action by that delay.
  """
  @spec retention(Spark.Dsl.t() | Ash.Resource.t()) :: retention()
  def retention(resource) do
    case retention_policy(resource) do
      {action, opts} when is_atom(action) and is_list(opts) -> {action, Keyword.get(opts, :after)}
      action when is_atom(action) -> {action, nil}
    end
  end

  @spec max_attempts(Spark.Dsl.t() | Ash.Resource.t()) :: pos_integer()
  def max_attempts(resource),
    do: Extension.get_opt(resource, [:durable_workflow], :max_attempts, 3)

  @spec inputs(Spark.Dsl.t() | Ash.Resource.t()) :: [AshDurableWorkflow.Dsl.Input.t()]
  def inputs(resource), do: Extension.get_entities(resource, [:durable_workflow])
end
