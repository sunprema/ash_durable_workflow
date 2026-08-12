# AshDurableWorkflow — User Guide

A practical, task-oriented guide for developers building durable workflows with
`AshDurableWorkflow`. For the architectural overview see [HLD.md](./HLD.md); for a
quick API reference see [README.md](./README.md) and [usage-rules.md](./usage-rules.md).

---

## Table of contents

1. [What this library does](#1-what-this-library-does)
2. [Mental model](#2-mental-model)
3. [Installation & setup](#3-installation--setup)
4. [Your first durable workflow](#4-your-first-durable-workflow)
5. [Writing durable-safe Reactor steps](#5-writing-durable-safe-reactor-steps)
6. [Configuring the workflow (DSL reference)](#6-configuring-the-workflow-dsl-reference)
7. [Running and resuming workflows](#7-running-and-resuming-workflows)
8. [Retention & cleanup](#8-retention--cleanup)
9. [Observability & operations](#9-observability--operations)
10. [Testing your workflows](#10-testing-your-workflows)
11. [Troubleshooting](#11-troubleshooting)
12. [Quick reference](#12-quick-reference)

---

## 1. What this library does

`AshDurableWorkflow` makes an `Ash.Reactor` workflow **durable**. It runs your Reactor
**one step at a time** inside an Oban job, serializes the Reactor's state to a database
row after every step, and — if the process crashes or the node is redeployed — **resumes
from the last checkpoint** instead of starting over.

The three guarantees you get:

- **Exactly-once-on-resume** — a completed step is never re-run when a workflow resumes.
- **Resumable** — execution picks up at the last checkpoint after a crash or restart.
- **Retried with backoff** — failures are retried by Oban with exponential backoff.

### Is it the right tool?

It fits a **multi-step process tied to a record, where steps have external side effects
that must not be repeated, and the whole thing must survive crashes and deploys** — checkout
sagas, account provisioning, cross-service sync, billing lifecycles, approval workflows,
deployment orchestration, expensive pipelines.

It is **not** a good fit for:

- Heavy parallel fan-out — execution is sequential (`async?: false`).
- Very high-frequency tiny jobs — every step does a DB write.
- Workflows whose intermediate state isn't serializable (PIDs, sockets, refs, funs).

For those, use plain `Ash.Reactor`, a bare Oban worker, or `Task.async_stream`.

---

## 2. Mental model

The engine drives this loop (in `AshDurableWorkflow.Runner`):

```
Reactor.run(reactor, inputs, ctx, max_iterations: 1, async?: false)
```

- After each iteration the executor returns `{:halted, reactor}`.
- That struct is serialized with `:erlang.term_to_binary/1` into a `WorkflowState` row
  **before** the next step runs — that's the checkpoint.
- On `{:ok, result}` the workflow is marked `:completed` and the retention policy is applied.
- On `{:error, reason}` the Oban job fails and retries; the retry finds the `:halted`
  checkpoint and resumes rather than restarting.

```
run_workflow(record)  ──►  Oban job  ──►  AshDurableWorkflow.Worker
                                                │ find/create WorkflowState (isolated table)
                                                ▼
                            AshDurableWorkflow.Runner
              ┌──────────────── loop one step at a time ────────────────┐
              │  {:halted, reactor} ──► term_to_binary ──► checkpoint row │
              └──────────────────────────────────────────────────────────┘
                                                │
                          {:ok, result} ──► apply retention policy
```

Two rules fall directly out of this model and drive everything below:

1. **State must be serializable.** Anything sitting in the Reactor's state at a step
   boundary — step results, inputs — must survive `term_to_binary`/`binary_to_term`. No
   PIDs, refs, ports, or anonymous functions.
2. **A *failing* step may run more than once.** Completed steps never re-run, but a step
   that crashes before its checkpoint will be retried — so external side effects need
   idempotency keys (see §5).

---

## 3. Installation & setup

You need a host application already using **Ash + PostgreSQL (`AshPostgres`)** and **Oban**.

### Recommended: Igniter installer

```bash
mix igniter.install ash_durable_workflow
```

This:

- adds `ash_postgres` and `oban`, and runs `oban.install`,
- adds a `:durable_workflow` Oban queue,
- points checkpoint storage at your repo: `config :ash_durable_workflow, :repo, MyApp.Repo`,
- registers `AshDurableWorkflow.Domain` (which hosts the isolated `WorkflowState` storage)
  in your `:ash_domains`.

Then generate and run migrations:

```bash
mix ash.codegen install_ash_durable_workflow   # storage table + Oban tables
mix ash.migrate
```

### Manual setup

Add the dependency:

```elixir
def deps do
  [{:ash_durable_workflow, "~> 0.1.0"}]
end
```

Configure the repo, the domain, and the Oban queue:

```elixir
# config/config.exs
config :ash_durable_workflow, :repo, MyApp.Repo
config :my_app, ash_domains: [..., AshDurableWorkflow.Domain]
config :my_app, Oban, queues: [durable_workflow: 10, ...]
```

> The `:repo` is read at **compile time** (`Application.compile_env/3`). If you change it,
> recompile the dependency (`mix deps.compile ash_durable_workflow --force`).

Then run `mix ash.codegen` / `mix ash.migrate` to create the
`ash_durable_workflow_states` table and Oban's tables.

---

## 4. Your first durable workflow

There are three pieces: the **steps**, the **Reactor** that wires them together, and the
**resource** that makes the workflow durable.

### Step 1 — Define the Reactor steps

Each step is a `Reactor.Step` that performs one unit of work — ideally one external side
effect, guarded by an idempotency key.

```elixir
defmodule MyApp.Checkout.ChargePayment do
  use Reactor.Step

  def run(%{order_id: order_id, amount: amount}, _context, _opts) do
    # Idempotency key derived from the order: a retry never double-charges.
    case MyApp.Payments.charge(amount, idempotency_key: "charge:#{order_id}") do
      {:ok, %{id: charge_id}} -> {:ok, charge_id}
      {:error, reason} -> {:error, reason}
    end
  end
end
```

### Step 2 — Wire steps into a Reactor

```elixir
defmodule MyApp.Checkout.Reactor do
  use Reactor

  input :order_id
  input :amount

  step :charge, MyApp.Checkout.ChargePayment do
    argument :order_id, input(:order_id)
    argument :amount, input(:amount)
  end

  step :reserve, MyApp.Checkout.ReserveInventory do
    argument :order_id, input(:order_id)
    argument :charge_id, result(:charge)   # depends on :charge having completed
  end

  step :notify, MyApp.Checkout.SendConfirmation do
    argument :order_id, input(:order_id)
    argument :charge_id, result(:charge)
  end

  return :notify
end
```

### Step 3 — Make the workflow durable on a resource

```elixir
defmodule MyApp.Order do
  use Ash.Resource,
    domain: MyApp.Sales,
    data_layer: AshPostgres.DataLayer,
    extensions: [AshDurableWorkflow]      # add the extension

  durable_workflow do
    reactor MyApp.Checkout.Reactor
    retention_policy {:destroy, after: {7, :days}}   # keep a week, then delete

    # Map Reactor inputs from the record (or from static values):
    input :order_id, {:attr, :id}
    input :amount, {:attr, :total_cents}
  end

  # ... attributes (incl. :total_cents), actions ...
end
```

### Step 4 — Run it

```elixir
AshDurableWorkflow.run_workflow(order)
```

That enqueues an Oban job. The worker resolves the inputs from the record, runs the Reactor
step-by-step with a checkpoint after each step, and applies the retention policy on success.

**Why durability matters here:** if the node dies after `:charge` and `:reserve` but before
`:notify`, Oban re-runs the job and the worker resumes at `:notify` — the card is **not**
charged again and stock is **not** reserved again, because those steps already completed and
their results live in the checkpoint.

---

## 5. Writing durable-safe Reactor steps

Three rules to internalize. Every gotcha in this library traces back to one of them.

### Rule 1 — Keep everything in state serializable

Step results and inputs are serialized after each step. Pass **references**, not live
resources or big blobs:

```elixir
# GOOD — pass an S3 key / id forward
{:ok, "s3://bucket/exports/#{order_id}.csv"}

# BAD — a PID, socket, or open file handle cannot be serialized
{:ok, file_handle}
```

Passing large binaries also works but is wasteful: the *entire* Reactor state (including that
blob) is re-serialized after **every** subsequent step. Prefer references like S3 keys or row
ids and re-fetch when needed.

### Rule 2 — Make external side effects idempotent

A step that *fails* (crashes before its checkpoint) is retried by Oban, so it may execute
more than once. Use an idempotency key derived from stable data so the retry is a no-op
at the external service:

```elixir
MyApp.Payments.charge(amount, idempotency_key: "charge:#{order_id}")
MyApp.Inventory.reserve(order_id, idempotency_key: "reserve:#{order_id}")
```

Completed steps are never re-run on resume — idempotency only has to cover a crash *during*
a step.

### Rule 3 — Async is disabled

The engine forces `async?: false`. There can be no in-flight async tasks at a checkpoint
boundary (tasks can't be serialized). Reactors that rely on async fan-out still run, but
**sequentially**. If you need true parallelism, this isn't the right tool for that part.

### Need rollback, not just idempotency?

Idempotency keys cover the common at-least-once case and are simpler. If you genuinely need
to **undo** completed steps on a later failure (e.g. refund a charge when shipping turns out
to be impossible), use Reactor's `compensate/4` and `undo/4` step callbacks — see the
[Reactor docs](https://hexdocs.pm/reactor).

### A note on `{:halt, value}`

Returning `{:halt, value}` from a step means "complete this step with `value`, then pause" —
it stores the result and drops the step; it does **not** re-run on resume. Durable
checkpointing does **not** depend on your steps returning `{:halt, ...}`; the engine
checkpoints automatically after every iteration.

---

## 6. Configuring the workflow (DSL reference)

Everything goes inside the `durable_workflow do ... end` block.

| Option             | Type                                   | Default            | Meaning |
| ------------------ | -------------------------------------- | ------------------ | ------- |
| `reactor`          | module **(required)**                  | —                  | The `Reactor` module to run durably. |
| `queue`            | atom                                   | `:durable_workflow`| Oban queue the workflow job runs in. |
| `max_attempts`     | positive integer                       | `3`                | How many times Oban will attempt the job. |
| `retention_policy` | atom or `{action, after: schedule_in}` | `:clear_state`     | What to do with the checkpoint on success (see §8). |
| `input`            | entity (repeatable)                    | —                  | Map a Reactor input to a record attribute or static value. |

### Mapping inputs

The `input` entity binds a **Reactor input name** to a **source**:

```elixir
input :order_id, {:attr, :id}     # read the :id attribute off the record
input :amount,   {:attr, :total_cents}
input :region,   {:value, "us"}   # a literal/static value
```

- `{:attr, :field}` reads `record.field` (via `Map.fetch!/2` — the field must exist).
- `{:value, term}` injects a literal. The term must be serializable.

Extra inputs passed at call time are **merged over** these and take precedence (see §7).

### Introspecting configuration

`AshDurableWorkflow.Info` reads the config back out, handy in tests or tooling:

```elixir
AshDurableWorkflow.Info.reactor(MyApp.Order)           # => MyApp.Checkout.Reactor
AshDurableWorkflow.Info.queue(MyApp.Order)             # => :durable_workflow
AshDurableWorkflow.Info.max_attempts(MyApp.Order)      # => 3
AshDurableWorkflow.Info.retention_policy(MyApp.Order)  # raw DSL value
AshDurableWorkflow.Info.retention(MyApp.Order)         # normalized {action, schedule_in | nil}
AshDurableWorkflow.Info.inputs(MyApp.Order)            # => [%Input{...}, ...]
```

---

## 7. Running and resuming workflows

### Starting (and resuming) a workflow

```elixir
# Enqueues an Oban job for this record.
AshDurableWorkflow.run_workflow(order)

# Extra inputs are merged OVER the DSL inputs and take precedence:
AshDurableWorkflow.run_workflow(order, %{coupon: "SAVE10"})
```

`run_workflow/2` returns the result of `Oban.insert/1` — `{:ok, %Oban.Job{}}` or
`{:error, changeset_or_reason}`.

> **Always go through `run_workflow/2`.** Do not call `Reactor.run/4` directly for a durable
> workflow — only `run_workflow/2` routes execution through the checkpointing worker.

### How resumption works

When the worker runs, it looks for an existing checkpoint for that resource + record id with
status `:pending` or `:halted` (most recent first). If one exists, execution **resumes** from
it; otherwise a fresh `WorkflowState` is created. This is automatic — you don't pass a
checkpoint id. Re-enqueuing the same record while a checkpoint is in flight resumes the same
workflow rather than starting a parallel one.

### Lifecycle / statuses

A `WorkflowState` row moves through these statuses (`AshDurableWorkflow.Storage.WorkflowState`):

| Status       | Meaning |
| ------------ | ------- |
| `:pending`   | Row created, not yet stepped. |
| `:running`   | Reserved for in-flight execution. |
| `:halted`    | Checkpointed mid-flight; resumable. |
| `:completed` | Reactor returned `{:ok, result}`. |
| `:failed`    | Terminal: the **final** Oban attempt errored. Non-final step errors leave the row `:halted`/`:pending` so retries resume it. |

A failed or halted workflow **keeps** its checkpoint so it can resume. Retention (§8) only
runs on success.

---

## 8. Retention & cleanup

`retention_policy` decides what happens to the checkpoint row **when a workflow completes
successfully**. There are two forms.

### Immediate (a bare atom)

| Policy         | Effect                                                            |
| -------------- | ---------------------------------------------------------------- |
| `:keep`        | Retain the record and its serialized state (full audit trail).   |
| `:clear_state` | Keep the record, nil out the heavy binary state. **(default)**   |
| `:destroy`     | Delete the checkpoint record entirely.                           |

```elixir
retention_policy :keep         # full audit trail of every step
retention_policy :clear_state  # default — keep metadata, drop the heavy blob
retention_policy :destroy      # remove the row outright
```

### Deferred (time-based)

Keep the completed checkpoint for a while, then apply `:clear_state` or `:destroy` later via
a scheduled Oban job (`AshDurableWorkflow.RetentionWorker`). The `after:` value follows
Oban's `schedule_in` convention — seconds as a positive integer, or a `{count, unit}` tuple:

```elixir
retention_policy {:destroy, after: {24, :hour}}      # keep a day for audit, then delete
retention_policy {:clear_state, after: {7, :days}}   # keep state a week, then nil it
retention_policy {:destroy, after: 3600}             # seconds also work
```

Units: `:second(s)`, `:minute(s)`, `:hour(s)`, `:day(s)`, `:week(s)`.

A **compile-time verifier** validates the `after:` value and rejects `:keep` with a delay
(there's nothing to defer). The deferred job targets that specific row and **no-ops** if the
row was already removed or the workflow re-ran.

### Global cleanup sweep

Independent of `retention_policy`, `AshDurableWorkflow.CleanupWorker` bulk-destroys
**completed** checkpoints older than a cutoff — a useful catch-all (e.g. for workflows
configured with `:keep`). Enqueue it directly:

```elixir
# Destroy checkpoints completed more than 7 days ago (argument is in seconds).
AshDurableWorkflow.CleanupWorker.schedule(7 * 24 * 60 * 60)
```

Or wire it to your Oban `Cron` plugin to run on a schedule:

```elixir
config :my_app, Oban,
  plugins: [
    {Oban.Plugins.Cron,
     crontab: [
       # nightly: remove checkpoints completed more than 7 days ago
       {"0 3 * * *", AshDurableWorkflow.CleanupWorker, args: %{"older_than_seconds" => 604_800}}
     ]}
  ]
```

### Choosing a policy

- Need an audit trail of every step? `:keep`, plus a `CleanupWorker` sweep to bound growth.
- Want to keep "this order's workflow ran and succeeded" but not the heavy blob? `:clear_state`
  (the default).
- Workflow is transient and you don't care once it's done? `:destroy`, or `{:destroy, after: …}`
  to keep a support window first.

---

## 9. Observability & operations

- **Checkpoints** live in `ash_durable_workflow_states`, isolated from your domain tables.
  Query them through the `WorkflowState` resource (it has a standard `:read`) or with SQL by
  `resource` + `resource_id`.
- **Jobs** are ordinary Oban jobs in the `:durable_workflow` queue — inspect, retry, or cancel
  them with your usual Oban tooling (Oban Web, `Oban.Job` queries, etc.).
- **Retries & backoff** are Oban's: tune with `max_attempts` in the DSL, and Oban's backoff
  configuration globally.
- **Failures**: a step error on a non-final attempt leaves the `WorkflowState` resumable
  (`:halted`/`:pending`) so the automatic Oban retry resumes from the last checkpoint.
  Only when the final attempt errors is the row marked `:failed` (terminal), with its last
  checkpoint kept intact for post-mortem inspection or a manual re-drive via
  `run_workflow/2` after fixing the cause (note: a `:failed` row is not auto-resumed; a
  new run starts fresh).

---

## 10. Testing your workflows

A few patterns that work well:

```elixir
# 1. Run the worker inline rather than through the queue (Oban testing mode),
#    or drain the queue and assert on the result.
Oban.Testing.with_testing_mode(:inline, fn ->
  {:ok, _job} = AshDurableWorkflow.run_workflow(order)
end)

# 2. Assert on the checkpoint row's final status.
require Ash.Query

[state] =
  AshDurableWorkflow.Storage.WorkflowState
  |> Ash.Query.filter(resource_id == ^order.id)
  |> Ash.read!()

assert state.status == :completed

# 3. Verify resumability: have a step crash on its first invocation, run the job,
#    let Oban retry, and assert the earlier (already-completed) steps did NOT run again.
```

Tips:

- Use globally-unique values for any identity fields in fixtures to avoid deadlocks in
  concurrent tests (`System.unique_integer([:positive])`).
- Test the configuration with `AshDurableWorkflow.Info.*` rather than reaching into internals.
- For deferred retention, assert that a `RetentionWorker` job was enqueued with the expected
  `schedule_in`, rather than waiting real time.

---

## 11. Troubleshooting

| Symptom | Likely cause | Fix |
| ------- | ------------ | --- |
| `ArgumentError` / serialization error mid-workflow | A step result or input contains a PID, ref, port, or function | Return serializable references only (§5, Rule 1). |
| An external side effect happened twice | A step failed and was retried without an idempotency guard | Add an idempotency key derived from stable data (§5, Rule 2). |
| Reactor steps you expected to run in parallel ran sequentially | The engine forces `async?: false` | Expected — durable execution is sequential. Move fan-out outside the durable workflow. |
| Compile error on `retention_policy` | Invalid `after:`, or `:keep` with a delay | Use a valid `schedule_in` (seconds or `{count, unit}`); `:keep` can't be deferred (§8). |
| `KeyError` resolving an input | `{:attr, :field}` names a field the record doesn't have | Map an existing attribute, or use `{:value, term}`. |
| Checkpoints never get cleaned up | Policy is `:keep` (or `:clear_state`, which keeps the row) | Add a `CleanupWorker` sweep, or use `:destroy` / a deferred policy (§8). |
| Changed `:repo` config but storage still points at the old repo | `:repo` is read at compile time | `mix deps.compile ash_durable_workflow --force`. |
| Workflow restarts from scratch instead of resuming | Calling `Reactor.run/4` directly instead of `run_workflow/2` | Always start via `AshDurableWorkflow.run_workflow/2` (§7). |

---

## 12. Quick reference

**Declare a workflow**

```elixir
use Ash.Resource, extensions: [AshDurableWorkflow]

durable_workflow do
  reactor MyApp.SomeReactor
  queue :durable_workflow                    # default
  max_attempts 3                             # default
  retention_policy :clear_state              # default
  input :some_input, {:attr, :id}
  input :other,      {:value, "literal"}
end
```

**Run it**

```elixir
AshDurableWorkflow.run_workflow(record)
AshDurableWorkflow.run_workflow(record, %{extra: "input"})   # extra wins
```

**Retention policies**

```elixir
:keep | :clear_state | :destroy
{:clear_state, after: {7, :days}}
{:destroy, after: {24, :hour}}
{:destroy, after: 3600}                       # seconds
```

**Cleanup sweep**

```elixir
AshDurableWorkflow.CleanupWorker.schedule(7 * 24 * 60 * 60)   # seconds
```

**Key modules**

| Module | Responsibility |
| ------ | -------------- |
| `AshDurableWorkflow`                       | DSL extension + `run_workflow/2` entrypoint. |
| `AshDurableWorkflow.Info`                  | Introspection of the `durable_workflow` config. |
| `AshDurableWorkflow.Worker`                | Oban worker: start/resume, input resolution, retention. |
| `AshDurableWorkflow.Runner`                | Drives the Reactor and checkpoints after each step. |
| `AshDurableWorkflow.Storage.WorkflowState` | Isolated checkpoint storage resource. |
| `AshDurableWorkflow.RetentionWorker`       | Applies a deferred (`after:`) retention action. |
| `AshDurableWorkflow.CleanupWorker`         | Global time-based cleanup sweep. |
</content>
</invoke>
