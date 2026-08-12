defmodule AshDurableWorkflow.WorkerTest do
  use AshDurableWorkflow.DataCase, async: true
  use Oban.Testing, repo: AshDurableWorkflow.Repo

  alias AshDurableWorkflow.Storage.WorkflowState
  alias AshDurableWorkflow.TestReactors.{Counters, Linear}
  alias AshDurableWorkflow.TestSupport.{FlakyOrder, Order}

  require Ash.Query

  defp create_order(start \\ 10), do: Order.create!(start)

  defp states_for(order, resource \\ Order) do
    resource_name = Atom.to_string(resource)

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

  describe "step errors across Oban retries" do
    defp flaky_args(order, key, fail_times) do
      %{
        "resource" => Atom.to_string(FlakyOrder),
        "resource_id" => order.id,
        "inputs" => %{"key" => key, "fail_times" => fail_times}
      }
    end

    test "a transient step error resumes from the checkpoint on retry, not from step 1" do
      order = FlakyOrder.create!(10)
      key = "worker-#{order.id}"
      args = flaky_args(order, key, 1)

      # Attempt 1 of 3: step :b errors. The checkpoint must stay resumable.
      assert {:error, _reason} =
               perform_job(AshDurableWorkflow.Worker, args, attempt: 1, max_attempts: 3)

      assert [state] = states_for(order, FlakyOrder)
      assert state.status == :halted
      refute is_nil(state.state)

      # Attempt 2 resumes: :a is NOT re-executed, :b succeeds on its 2nd run.
      assert {:ok, 13} =
               perform_job(AshDurableWorkflow.Worker, args, attempt: 2, max_attempts: 3)

      assert [state] = states_for(order, FlakyOrder)
      assert state.status == :completed
      assert Counters.executions(key, :a) == 1
      assert Counters.executions(key, :b) == 2
      assert Counters.executions(key, :c) == 1
    end

    test "marks the workflow :failed only when Oban attempts are exhausted" do
      order = FlakyOrder.create!(10)
      key = "worker-final-#{order.id}"
      args = flaky_args(order, key, 999)

      # Non-final attempt: still resumable.
      assert {:error, _reason} =
               perform_job(AshDurableWorkflow.Worker, args, attempt: 2, max_attempts: 3)

      assert [state] = states_for(order, FlakyOrder)
      assert state.status == :halted

      # Final attempt: terminal.
      assert {:error, _reason} =
               perform_job(AshDurableWorkflow.Worker, args, attempt: 3, max_attempts: 3)

      assert [state] = states_for(order, FlakyOrder)
      assert state.status == :failed
      # The last checkpoint is kept for post-mortem inspection.
      refute is_nil(state.state)
    end
  end
end
