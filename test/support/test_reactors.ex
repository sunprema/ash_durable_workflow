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

  defmodule Linear do
    @moduledoc "start -> a(+1) -> b(+1) -> c(*2). With start=10, result=24."
    use Reactor

    input :start

    step :a, Tick do
      argument :label, value(:a)
      argument :n, input(:start)
    end

    step :b, Tick do
      argument :label, value(:b)
      argument :n, result(:a)
    end

    step :c, Tick do
      argument :label, value(:c)
      argument :n, result(:b)
    end

    return :c
  end
end
