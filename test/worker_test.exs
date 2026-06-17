defmodule AshDurableWorkflow.WorkerTest do
  use AshDurableWorkflow.DataCase, async: true
  use Oban.Testing, repo: AshDurableWorkflow.Repo

  alias AshDurableWorkflow.Storage.WorkflowState
  alias AshDurableWorkflow.TestReactors.Linear
  alias AshDurableWorkflow.TestSupport.Order

  require Ash.Query

  defp create_order(start \\ 10), do: Order.create!(start)

  defp states_for(order) do
    resource_name = Atom.to_string(Order)

    WorkflowState
    |> Ash.Query.filter(resource == ^resource_name and resource_id == ^order.id)
    |> Ash.read!()
  end

  describe "run_workflow/2" do
    test "enqueues a job for the record on the configured queue" do
      order = create_order()

      assert {:ok, _job} = AshDurableWorkflow.run_workflow(order)

      assert_enqueued(
        worker: AshDurableWorkflow.Worker,
        queue: :durable_workflow,
        args: %{"resource" => Atom.to_string(Order), "resource_id" => order.id}
      )
    end
  end

  describe "perform/1" do
    test "runs the workflow to completion, resolving inputs from the record" do
      order = create_order(10)

      assert {:ok, 24} =
               perform_job(AshDurableWorkflow.Worker, %{
                 "resource" => Atom.to_string(Order),
                 "resource_id" => order.id
               })

      # :clear_state retention -> one completed row with the heavy blob nilified.
      assert [state] = states_for(order)
      assert state.status == :completed
      assert is_nil(state.state)
    end

    test "extra inputs are merged over DSL inputs" do
      # The record's :start is 100, but an explicit input overrides it: 5 -> 6 -> 7 -> 14.
      order = create_order(100)

      assert {:ok, 14} =
               perform_job(AshDurableWorkflow.Worker, %{
                 "resource" => Atom.to_string(Order),
                 "resource_id" => order.id,
                 "inputs" => %{"start" => 5}
               })
    end

    test "resumes an existing checkpoint instead of creating a new one" do
      order = create_order(10)
      resource_name = Atom.to_string(Order)

      # Seed a halted checkpoint as if a previous attempt crashed after step :a.
      {:halted, halted} =
        Reactor.run(Linear, %{start: 10}, %{}, max_iterations: 1, async?: false)

      seeded =
        WorkflowState.create_state!(resource_name, order.id, Linear, %{
          state: :erlang.term_to_binary(halted),
          status: :halted
        })

      assert {:ok, 24} =
               perform_job(AshDurableWorkflow.Worker, %{
                 "resource" => resource_name,
                 "resource_id" => order.id
               })

      # No duplicate row: it resumed `seeded` rather than starting fresh.
      assert [state] = states_for(order)
      assert state.id == seeded.id
      assert state.status == :completed
    end
  end
end
