defmodule AshDurableWorkflow.Storage.WorkflowStateTest do
  use AshDurableWorkflow.DataCase, async: true

  alias AshDurableWorkflow.Storage.WorkflowState

  defp record_id, do: Ash.UUID.generate()

  describe "create_state/3" do
    test "creates a pending state with no binary by default" do
      state =
        WorkflowState.create_state!("MyApp.Order", record_id(), MyApp.OrderReactor)

      assert state.resource == "MyApp.Order"
      assert state.reactor_module == MyApp.OrderReactor
      assert state.status == :pending
      assert is_nil(state.state)
    end

    test "accepts an initial serialized state and status" do
      blob = :erlang.term_to_binary(%{step: 1})

      state =
        WorkflowState.create_state!("MyApp.Order", record_id(), MyApp.OrderReactor, %{
          state: blob,
          status: :running
        })

      assert state.status == :running
      assert :erlang.binary_to_term(state.state) == %{step: 1}
    end

    test "rejects an unknown status" do
      assert_raise Ash.Error.Invalid, fn ->
        WorkflowState.create_state!("MyApp.Order", record_id(), MyApp.OrderReactor, %{
          status: :bogus
        })
      end
    end
  end

  describe "checkpoint/2" do
    test "updates the serialized blob and status" do
      state = WorkflowState.create_state!("MyApp.Order", record_id(), MyApp.OrderReactor)
      blob = :erlang.term_to_binary({:reactor, :halted, [1, 2, 3]})

      updated = WorkflowState.checkpoint!(state, %{state: blob, status: :halted})

      assert updated.id == state.id
      assert updated.status == :halted
      assert :erlang.binary_to_term(updated.state) == {:reactor, :halted, [1, 2, 3]}
    end
  end

  describe "clear_state/1 (retention :clear_state)" do
    test "nullifies the binary but keeps the record" do
      state =
        WorkflowState.create_state!("MyApp.Order", record_id(), MyApp.OrderReactor, %{
          state: :erlang.term_to_binary(:big),
          status: :completed
        })

      cleared = WorkflowState.clear_state!(state)

      assert is_nil(cleared.state)
      assert cleared.status == :completed
      assert WorkflowState.read_states!() |> Enum.map(& &1.id) |> Enum.member?(cleared.id)
    end
  end

  describe "destroy_state/1 (retention :destroy)" do
    test "removes the record entirely" do
      state = WorkflowState.create_state!("MyApp.Order", record_id(), MyApp.OrderReactor)

      :ok = WorkflowState.destroy_state!(state)

      refute WorkflowState.read_states!() |> Enum.map(& &1.id) |> Enum.member?(state.id)
    end
  end
end
