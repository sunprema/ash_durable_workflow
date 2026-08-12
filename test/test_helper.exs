ExUnit.start()

# Cross-process execution counters used by the Flaky test reactor.
:ets.new(AshDurableWorkflow.TestReactors.Counters.table(), [
  :named_table,
  :public,
  :set,
  write_concurrency: true
])

Ecto.Adapters.SQL.Sandbox.mode(AshDurableWorkflow.Repo, :manual)
