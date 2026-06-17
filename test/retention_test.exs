defmodule AshDurableWorkflow.RetentionTest do
  use AshDurableWorkflow.DataCase, async: true
  use Oban.Testing, repo: AshDurableWorkflow.Repo

  alias AshDurableWorkflow.{CleanupWorker, RetentionWorker}
  alias AshDurableWorkflow.Storage.WorkflowState
  alias AshDurableWorkflow.TestReactors.Linear
  alias AshDurableWorkflow.TestSupport.{OrderDelayed, OrderDestroy, OrderKeep}

  require Ash.Query

  defp states_for(resource, record) do
    resource_name = Atom.to_string(resource)

    WorkflowState
    |> Ash.Query.filter(resource == ^resource_name and resource_id == ^record.id)
    |> Ash.read!()
  end

  defp perform(resource, record) do
    perform_job(AshDurableWorkflow.Worker, %{
      "resource" => Atom.to_string(resource),
      "resource_id" => record.id
    })
  end

  describe "on-completion retention policies" do
    test ":keep retains the record and its serialized state" do
      order = OrderKeep.create!(10)

      assert {:ok, 24} = perform(OrderKeep, order)

      assert [state] = states_for(OrderKeep, order)
      assert state.status == :completed
      refute is_nil(state.state)
    end

    test ":destroy removes the record entirely" do
      order = OrderDestroy.create!(10)

      assert {:ok, 24} = perform(OrderDestroy, order)

      assert states_for(OrderDestroy, order) == []
    end
  end

  describe "time-based cleanup" do
    setup do
      # A completed checkpoint that finished "an hour ago".
      old =
        WorkflowState.create_state!("MyApp.Old", Ash.UUID.generate(), Linear, %{
          status: :completed,
          state: :erlang.term_to_binary(:done)
        })

      old =
        Ash.Seed.update!(old, %{updated_at: DateTime.add(DateTime.utc_now(), -3600, :second)})

      # A freshly completed checkpoint.
      recent =
        WorkflowState.create_state!("MyApp.Recent", Ash.UUID.generate(), Linear, %{
          status: :completed
        })

      %{old: old, recent: recent}
    end

    test "destroys only completed checkpoints older than the cutoff", %{old: old, recent: recent} do
      cutoff = DateTime.add(DateTime.utc_now(), -600, :second)

      assert {:ok, 1} = CleanupWorker.destroy_completed_before(cutoff)

      ids = WorkflowState.read_states!() |> Enum.map(& &1.id)
      refute old.id in ids
      assert recent.id in ids
    end

    test "the worker performs the cleanup from job args", %{old: old} do
      assert {:ok, %{destroyed: 1}} =
               perform_job(CleanupWorker, %{"older_than_seconds" => 600})

      refute old.id in (WorkflowState.read_states!() |> Enum.map(& &1.id))
    end
  end

  describe "deferred retention ({:destroy, after: ...})" do
    test "completion keeps the record and schedules a delayed RetentionWorker job" do
      order = OrderDelayed.create!(10)

      assert {:ok, 24} = perform(OrderDelayed, order)

      # Not destroyed immediately — the row and its state survive until the timer fires.
      assert [state] = states_for(OrderDelayed, order)
      assert state.status == :completed
      refute is_nil(state.state)

      # A destroy job is scheduled ~1 hour out for this specific row.
      assert_enqueued(
        worker: RetentionWorker,
        args: %{"workflow_state_id" => state.id, "action" => "destroy"}
      )

      [job] = all_enqueued(worker: RetentionWorker)
      expected = DateTime.add(DateTime.utc_now(), 3600, :second)
      assert_in_delta DateTime.to_unix(job.scheduled_at), DateTime.to_unix(expected), 30
    end

    test "RetentionWorker applies the action to the specific row when it fires" do
      order = OrderDelayed.create!(10)
      {:ok, 24} = perform(OrderDelayed, order)
      [state] = states_for(OrderDelayed, order)

      assert :ok =
               perform_job(RetentionWorker, %{
                 "workflow_state_id" => state.id,
                 "action" => "destroy"
               })

      assert states_for(OrderDelayed, order) == []
    end

    test "RetentionWorker is a no-op when the row is already gone" do
      missing_id = Ash.UUID.generate()

      assert :ok =
               perform_job(RetentionWorker, %{
                 "workflow_state_id" => missing_id,
                 "action" => "destroy"
               })
    end
  end

  describe "retention_policy verifier" do
    alias AshDurableWorkflow.Verifiers.ValidateRetentionPolicy, as: Verifier

    test "accepts the bare-atom policies" do
      assert Verifier.validate(:keep) == :ok
      assert Verifier.validate(:clear_state) == :ok
      assert Verifier.validate(:destroy) == :ok
    end

    test "accepts deferred policies with a valid Oban schedule_in" do
      assert Verifier.validate({:destroy, after: 3600}) == :ok
      assert Verifier.validate({:destroy, after: {24, :hour}}) == :ok
      assert Verifier.validate({:clear_state, after: {30, :days}}) == :ok
    end

    test "rejects an invalid `after:` unit" do
      assert {:error, message} = Verifier.validate({:destroy, after: {1, :fortnight}})
      assert message =~ "Invalid `after:` value"
    end

    test "rejects a non-positive `after:`" do
      assert {:error, _} = Verifier.validate({:destroy, after: 0})
      assert {:error, _} = Verifier.validate({:destroy, after: {-5, :hour}})
    end

    test "rejects a deferred policy missing `after:`" do
      assert {:error, message} = Verifier.validate({:destroy, []})
      assert message =~ "requires an `after:` option"
    end
  end
end
