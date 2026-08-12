defmodule AshDurableWorkflow.DataCase do
  @moduledoc """
  Test case for tests that touch the database via `AshDurableWorkflow.Repo`.

  Wraps each test in an Ecto SQL sandbox transaction so tests are isolated and
  can run concurrently (unless they opt out with `async: false`).
  """
  use ExUnit.CaseTemplate

  using do
    quote do
      alias AshDurableWorkflow.Repo
      import AshDurableWorkflow.DataCase
    end
  end

  setup tags do
    pid =
      Ecto.Adapters.SQL.Sandbox.start_owner!(AshDurableWorkflow.Repo, shared: not tags[:async])

    on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(pid) end)
    :ok
  end
end
