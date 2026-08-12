defmodule AshDurableWorkflow.RunnerTest do
  use AshDurableWorkflow.DataCase, async: true

  alias AshDurableWorkflow.Runner
  alias AshDurableWorkflow.Storage.WorkflowState
  alias AshDurableWorkflow.TestReactors.Linear

  setup do
    {:ok, counter} = start_supervised({Agent, fn -> %{} end})
    %{counter: counter, context: %{counter: counter}}
  end

  defp new_state do
    WorkflowState.create_state!("MyApp.Order", Ash.UUID.generate(), Linear)
  end

  defp counts(agent), do: Agent.get(agent, & &1)

  test "runs a workflow to completion and marks it completed", %{
    counter: counter,
    context: context
  } do
    {:ok, result, final} = Runner.run(new_state(), Linear, %{start: 10}, context)

    assert result == 24
    assert final.status == :completed
    # Each step executed exactly once.
    assert counts(counter) == %{a: 1, b: 1, c: 1}
  end

  test "checkpoints are persisted as it runs", %{context: context} do
    state = new_state()
    {:ok, _result, final} = Runner.run(state, Linear, %{start: 10}, context)

    reloaded = Ash.get!(WorkflowState, final.id)
    assert reloaded.status == :completed
  end

  test "resumes from a persisted checkpoint without re-running completed steps", %{
    counter: counter,
    context: context
  } do
    state = new_state()

    # Simulate a crash after the first step: run a single iteration by hand and
    # persist the halted struct, exactly as the Runner would have.
    {:halted, halted} =
      Reactor.run(Linear, %{start: 10}, context, max_iterations: 1, async?: false)

    crashed =
      WorkflowState.checkpoint!(state, %{
        state: :erlang.term_to_binary(halted),
        status: :halted
      })

    assert counts(counter) == %{a: 1}

    # Reload from the database (binary intact) and resume via the Runner.
    reloaded = Ash.get!(WorkflowState, crashed.id)
    {:ok, result, final} = Runner.run(reloaded, Linear, %{start: 10}, context)

    assert result == 24
    assert final.status == :completed
    # Step :a is NOT re-run on resume; b and c run once. a stays at 1.
    assert counts(counter) == %{a: 1, b: 1, c: 1}
  end

  test "a step error leaves the checkpoint resumable, not :failed" do
    alias AshDurableWorkflow.TestReactors.{Counters, Flaky}

    key = "runner-#{Ash.UUID.generate()}"
    state = WorkflowState.create_state!("MyApp.Order", Ash.UUID.generate(), Flaky)
    inputs = %{start: 10, key: key, fail_times: 1}

    {:error, _reason, after_error} = Runner.run(state, Flaky, inputs)

    # Step :a checkpointed, step :b errored — the row must stay resumable.
    assert after_error.status == :halted
    refute is_nil(after_error.state)
    assert Counters.executions(key, :a) == 1
    assert Counters.executions(key, :b) == 1

    # Resume from the persisted checkpoint: :a is not re-run, :b succeeds.
    reloaded = Ash.get!(WorkflowState, after_error.id)
    {:ok, result, final} = Runner.run(reloaded, Flaky, inputs)

    assert result == 13
    assert final.status == :completed
    assert Counters.executions(key, :a) == 1
    assert Counters.executions(key, :b) == 2
  end
end
