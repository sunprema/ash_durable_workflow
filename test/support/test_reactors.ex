defmodule AshDurableWorkflow.TestReactors do
  @moduledoc """
  Reactors and steps used by the test suite.

  Steps increment a per-label counter held in an Agent passed through the Reactor
  context under `:counter`, so tests can assert how many times each step actually
  executed (verifying idempotency across resume).
  """

  defmodule Tick do
    @moduledoc false
    use Reactor.Step

    @impl true
    def run(%{label: label, n: n}, context, _opts) do
      if agent = context[:counter] do
        Agent.update(agent, &Map.update(&1, label, 1, fn count -> count + 1 end))
      end

      {:ok, transform(label, n)}
    end

    defp transform(:a, n), do: n + 1
    defp transform(:b, n), do: n + 1
    defp transform(:c, n), do: n * 2
  end

  defmodule Counters do
    @moduledoc """
    ETS-backed per-(key, label) execution counters for tests that span multiple
    processes (the Worker runs steps outside the test process, so an Agent in
    the Reactor context can't be threaded through Oban job args).

    The table is created in `test_helper.exs`; keys are unique per test.
    """

    @table :adw_test_counters

    def table, do: @table

    def bump(key, label),
      do: :ets.update_counter(@table, {key, label}, 1, {{key, label}, 0})

    def executions(key, label) do
      case :ets.lookup(@table, {key, label}) do
        [{_k, count}] -> count
        [] -> 0
      end
    end
  end

  defmodule CountUp do
    @moduledoc false
    use Reactor.Step

    @impl true
    def run(%{key: key, label: label, n: n}, _context, _opts) do
      Counters.bump(key, label)
      {:ok, n + 1}
    end
  end

  defmodule FailNTimes do
    @moduledoc "Errors on its first `fail_times` executions, then succeeds with n + 1."
    use Reactor.Step

    @impl true
    def run(%{key: key, fail_times: fail_times, n: n}, _context, _opts) do
      if Counters.bump(key, :b) <= fail_times do
        {:error, :transient_boom}
      else
        {:ok, n + 1}
      end
    end
  end

  defmodule Flaky do
    @moduledoc """
    start -> a(+1) -> b(fails `fail_times` times, then +1) -> c(+1).
    With start=10, result=13. Executions are counted per `key` in `Counters`.
    """
    use Reactor

    input(:start)
    input(:key)
    input(:fail_times)

    step :a, CountUp do
      argument(:label, value(:a))
      argument(:key, input(:key))
      argument(:n, input(:start))
    end

    step :b, FailNTimes do
      argument(:key, input(:key))
      argument(:fail_times, input(:fail_times))
      argument(:n, result(:a))
    end

    step :c, CountUp do
      argument(:label, value(:c))
      argument(:key, input(:key))
      argument(:n, result(:b))
    end

    return(:c)
  end

  defmodule Alternate do
    @moduledoc """
    start -> a(+1). With start=10, result=11.

    Deliberately a different answer from `Linear` on the same input, so a test
    can tell *which* reactor ran rather than merely that one did.
    """
    use Reactor

    input(:start)

    step :a, Tick do
      argument(:label, value(:a))
      argument(:n, input(:start))
    end

    return(:a)
  end

  defmodule Linear do
    @moduledoc "start -> a(+1) -> b(+1) -> c(*2). With start=10, result=24."
    use Reactor

    input(:start)

    step :a, Tick do
      argument(:label, value(:a))
      argument(:n, input(:start))
    end

    step :b, Tick do
      argument(:label, value(:b))
      argument(:n, result(:a))
    end

    step :c, Tick do
      argument(:label, value(:c))
      argument(:n, result(:b))
    end

    return(:c)
  end
end
