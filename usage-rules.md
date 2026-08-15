# AshDurableWorkflow Usage Rules

AshDurableWorkflow makes `Ash.Reactor` workflows **durable**: it runs a Reactor one step at a
time via Oban, serializes the Reactor state to a database row after each step, and resumes
from the last checkpoint after a crash or restart — so each step runs **at most once**.

**Mental model:** the engine drives `Reactor.run(reactor, inputs, ctx, max_iterations: 1,
async?: false)` in a loop. After each step the executor returns `{:halted, reactor}`; that
struct is serialized (`:erlang.term_to_binary/1`) into a `WorkflowState` row before the next
step. On `{:error, _}` the Oban job fails and retries; the retry finds the `:halted`
checkpoint and resumes rather than restarting.

## Declaring a workflow

Add the extension to a resource and declare a `durable_workflow`:

```elixir
defmodule MyApp.Order do
  use Ash.Resource,
    domain: MyApp.Sales,
    data_layer: AshPostgres.DataLayer,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor MyApp.OrderReactor      # required: the Reactor module, or :runtime
    queue :durable_workflow         # Oban queue (default: :durable_workflow)
    max_attempts 3                  # Oban attempts (default: 3)

    # On completion. Immediate (bare atom) or deferred ({action, after: schedule_in}):
    retention_policy :clear_state                    # :keep | :clear_state | :destroy (default)
    # retention_policy {:destroy, after: {24, :hour}} # keep for a day, then delete

    input :order_id, {:attr, :id}   # map a Reactor input from a record attribute
    input :region, {:value, "us"}   # ...or from a static value
  end

  # ... attributes, actions ...
end
```

- `input` sources are `{:attr, :field}` (read from the record) or `{:value, term}` (literal).
- Introspect config with `AshDurableWorkflow.Info` (`reactor/1`, `queue/1`, `retention_policy/1`,
  `retention/1` — normalized `{action, schedule_in | nil}` — `max_attempts/1`, `inputs/1`).

## Running a workflow

```elixir
# Enqueues an Oban job that runs (or resumes) the workflow for this record.
AshDurableWorkflow.run_workflow(order)

# Extra inputs are merged OVER the DSL inputs and take precedence:
AshDurableWorkflow.run_workflow(order, %{coupon: "SAVE10"})

# The reactor may instead be chosen per run — the router shape, where one
# resource's records each decide which workflow they are:
AshDurableWorkflow.run_workflow(document, %{}, reactor: MyApp.RoutedFlow)
```

Do not call `Reactor.run/4` directly for a durable workflow — go through `run_workflow/2` so
execution is checkpointed and resumable.

## Rules and gotchas

- **A runtime reactor travels in the job's args, not re-derived per attempt.** `reactor
  :runtime` says the reactor is chosen per run and supplied to `run_workflow/3`; a run
  without one is an error, not a fallback. The chosen module goes into the Oban job, so a
  retry resumes the workflow that started rather than whatever a router would pick now —
  routing rules can change between the first attempt and the last. The name is resolved with
  `String.to_existing_atom/1`, so job args cannot mint module atoms, and a module this node
  has never loaded is refused with a message saying so.
- **Steps must be idempotent-safe but run once.** Across a resumed lifecycle each step executes
  at most once; completed steps are never re-run on resume. Still, design steps so a crash
  *during* a step (before its checkpoint) and a retry is safe.
- **Async is disabled.** The engine forces `async?: false` — there must be no in-flight async
  tasks at a checkpoint boundary (tasks can't be serialized). Reactors that rely on async
  fan-out will run sequentially under durable execution.
- **State is serialized with `:erlang.term_to_binary/1`.** Step results and inputs must be
  serializable terms (no PIDs, refs, funs, ports in the Reactor state).
- **Retention is applied on success** (see below). A failed/halted workflow keeps its checkpoint.
- **`{:halt, value}` in a Reactor step is "complete with `value`, then pause"** — it stores
  `value` as the step's result and drops the step; it does NOT re-run on resume. Durable
  checkpointing does not depend on user steps returning `{:halt, ...}`.

## Retention policies

`retention_policy` runs when a workflow completes. Two forms:

**Immediate** (a bare atom):

- `:keep` — retain the record and its serialized state (full audit trail).
- `:clear_state` — keep the record, nil out the heavy binary state (**default**).
- `:destroy` — delete the checkpoint record entirely.

**Deferred** (`{action, after: schedule_in}`) — keep the completed checkpoint, then apply
`:clear_state`/`:destroy` later via a scheduled Oban job. `after:` uses Oban's `schedule_in`
convention: seconds as a positive integer, or a `{count, unit}` tuple (`unit` ∈
`:second(s)`/`:minute(s)`/`:hour(s)`/`:day(s)`/`:week(s)`).

```elixir
retention_policy {:destroy, after: {24, :hour}}      # keep for a day, then delete
retention_policy {:clear_state, after: {7, :days}}   # keep state a week, then nil it
retention_policy {:destroy, after: 3600}             # seconds also work
```

A compile-time verifier rejects an invalid `after:` value (`:keep` cannot be deferred). The
deferred action targets the specific row and no-ops if it was already removed/re-run.

**Global sweep** (independent of `retention_policy`) — bulk-destroy completed checkpoints older
than a cutoff; wire to an Oban cron plugin, or call directly:

```elixir
AshDurableWorkflow.CleanupWorker.schedule(7 * 24 * 60 * 60)   # seconds
```

## Storage

Checkpoints live in `AshDurableWorkflow.Storage.WorkflowState` (table
`ash_durable_workflow_states`), isolated from consumer domain tables. Point it at the host repo:

```elixir
config :ash_durable_workflow, :repo, MyApp.Repo
```

Status values: `:pending`, `:running`, `:halted`, `:completed`, `:failed`.

`:failed` is **terminal**: it is set only when the *final* Oban attempt errors. A step
error on a non-final attempt leaves the checkpoint at `:pending`/`:halted` so the retry
resumes from it instead of restarting from step 1.

## Setup

Install with `mix igniter.install ash_durable_workflow` (adds `ash_postgres` + `oban`,
configures the queue and repo, registers `AshDurableWorkflow.Domain`). Then:

```bash
mix ash.codegen install_ash_durable_workflow   # storage + Oban migrations
mix ash.migrate
```
