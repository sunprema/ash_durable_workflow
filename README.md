# AshDurableWorkflow

A declarative, **durable** workflow engine for [Ash](https://ash-hq.org) applications.
It bridges `Ash.Reactor` and [Oban](https://hexdocs.pm/oban) so that workflows survive
application restarts and node crashes: the Reactor's state is checkpointed to a dedicated
database table after every step, and an interrupted workflow resumes from its last
checkpoint instead of starting over.

## How it works

```
run_workflow(record)  ──►  Oban job  ──►  AshDurableWorkflow.Worker
                                                │
                       find/create WorkflowState│  (isolated table)
                                                ▼
                            AshDurableWorkflow.Runner
              Reactor.run(reactor, inputs, ctx, max_iterations: 1, async?: false)
                                                │
                  ┌─────────────────────────────┤
        {:halted, reactor} ──► term_to_binary ──► checkpoint row ──┐
                  │                                                 │ loop
                  └◄────────────── binary_to_term ◄────────────────┘
                                                │
                          {:ok, result} ──► apply retention policy
```

The engine drives the Reactor **one step at a time**. After each step the executor returns
`{:halted, reactor}`; that struct is serialized (`:erlang.term_to_binary/1`) into a
`WorkflowState` row before the next step runs. If the worker process crashes, Oban retries
the job, the worker finds the existing `:halted` checkpoint, and execution resumes — each
step having run **at most once**.

> Execution is synchronous (`async?: false`): there must be no in-flight async tasks at a
> checkpoint boundary, since tasks cannot be serialized.

## When to use it

The sweet spot is a **multi-step process tied to a record, where steps have external side
effects that must not be repeated, and the whole thing must survive crashes and deploys**.
The three properties that make it a fit: steps run **exactly once** across resumes, execution
**resumes from the last checkpoint**, and failures get **Oban retries with backoff**.

- **Checkout / order fulfillment saga** — charge payment → reserve inventory → create shipment
  → send confirmation. A crash or retry must never double-charge or double-ship; exactly-once
  steps guarantee that.
- **Account provisioning / onboarding** — create the account, then provision external resources
  (billing customer, mailbox, workspace, API keys) and seed defaults. A mid-flow deploy resumes
  instead of re-creating half-provisioned resources.
- **Cross-service sync / publishing** — push a record to several third-party APIs (CRM, search
  index, analytics, social). If the third call fails, a retry resumes there rather than
  re-issuing the first two.
- **Billing & subscription lifecycle** — trial → convert → invoice → dunning. Long-running and
  spread over time; Oban retries/backoff handle a flaky payment processor.
- **Compliance / approval workflows** (KYC, loan underwriting, content moderation) — collect
  documents → run automated checks → human review → decide & notify. May span days; use
  `retention_policy :keep` to retain a full audit trail of every step.
- **Infrastructure / deployment orchestration** — provision database → run migrations → deploy
  → health-check → cut over traffic. Idempotent, resumable orchestration of risky steps.
- **Expensive data pipelines** — gather → transform → export → notify, where a crash shouldn't
  restart a costly early stage. (Pass *references* like S3 keys between steps, not large blobs —
  the Reactor state is serialized after every step.)

**Less suitable for:** heavy parallel fan-out (execution is sequential — `async?: false`),
very high-frequency tiny jobs (each step does a DB write), or workflows whose intermediate
state isn't serializable (PIDs, sockets, open files). For those, reach for plain `Ash.Reactor`,
a bare Oban worker, or `Task.async_stream`.

## Installation

### Recommended: Igniter installer

In a host application that already uses Ash + PostgreSQL:

```bash
mix igniter.install ash_durable_workflow
```

This adds `ash_postgres` and `oban`, runs `oban.install` (Oban config, supervision, and
migration), adds the `:durable_workflow` Oban queue, points the library's checkpoint storage
at your repo (`config :ash_durable_workflow, :repo, MyApp.Repo`), and registers
`AshDurableWorkflow.Domain` (which hosts the isolated `WorkflowState` storage) in your
`:ash_domains`. Then generate and run migrations:

```bash
mix ash.codegen install_ash_durable_workflow   # storage table + Oban tables
mix ash.migrate
```

### Manual

Add the dependency:

```elixir
def deps do
  [
    {:ash_durable_workflow, "~> 0.1.0"}
  ]
end
```

You need a PostgreSQL repo (`AshPostgres`) and Oban configured with a `:durable_workflow`
queue. Point the checkpoint storage at your repo and register the domain:

```elixir
# config/config.exs
config :ash_durable_workflow, :repo, MyApp.Repo
config :my_app, ash_domains: [..., AshDurableWorkflow.Domain]
config :my_app, Oban, queues: [durable_workflow: 10, ...]
```

The library also ships its own `AshDurableWorkflow.Repo`/`Domain`/Oban config so it stays
self-contained for development and testing.

## Usage

Add the extension to a resource and declare a workflow:

```elixir
defmodule MyApp.Order do
  use Ash.Resource,
    domain: MyApp.Sales,
    data_layer: AshPostgres.DataLayer,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor MyApp.OrderReactor      # the Reactor to run durably
    queue :durable_workflow         # Oban queue (default: :durable_workflow)
    max_attempts 3                  # Oban attempts (default: 3)

    # On completion. Immediate (bare atom) or deferred ({action, after: schedule_in}):
    retention_policy :clear_state                     # :keep | :clear_state | :destroy (default)
    # retention_policy {:destroy, after: {24, :hour}} # keep for a day, then delete

    input :order_id, {:attr, :id}   # map Reactor inputs from the record...
    input :region, {:value, "us"}   # ...or from a static value
  end

  # ... attributes, actions ...
end
```

Start (or resume) a workflow for a record:

```elixir
AshDurableWorkflow.run_workflow(order)

# Inputs supplied here are merged over the DSL inputs and take precedence:
AshDurableWorkflow.run_workflow(order, %{coupon: "SAVE10"})
```

This enqueues an Oban job. On success the configured `retention_policy` is applied.

## Example: a checkout saga

A four-step checkout — charge the card, reserve stock, create a shipment, send a confirmation.
Each step has an external side effect that must not be repeated.

```elixir
# 1. The steps. Each is a Reactor.Step that performs one side effect.

defmodule MyApp.Checkout.ChargePayment do
  use Reactor.Step

  def run(%{order_id: order_id, amount: amount}, _context, _opts) do
    # Pass an idempotency key derived from the order so a RETRY of this step
    # (after a crash, or an Oban retry) never charges the card twice.
    case MyApp.Payments.charge(amount, idempotency_key: "charge:#{order_id}") do
      {:ok, %{id: charge_id}} -> {:ok, charge_id}
      {:error, reason} -> {:error, reason}
    end
  end
end

defmodule MyApp.Checkout.ReserveInventory do
  use Reactor.Step
  def run(%{order_id: order_id}, _ctx, _opts) do
    MyApp.Inventory.reserve(order_id, idempotency_key: "reserve:#{order_id}")
  end
end

defmodule MyApp.Checkout.CreateShipment do
  use Reactor.Step
  def run(%{order_id: order_id}, _ctx, _opts) do
    MyApp.Shipping.create_shipment(order_id, idempotency_key: "ship:#{order_id}")
  end
end

defmodule MyApp.Checkout.SendConfirmation do
  use Reactor.Step
  def run(%{order_id: order_id, charge_id: charge_id}, _ctx, _opts) do
    MyApp.Mailer.send_confirmation(order_id, charge_id)
  end
end

# 2. The Reactor wires the steps into a dependency chain.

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

  step :ship, MyApp.Checkout.CreateShipment do
    argument :order_id, input(:order_id)
    argument :reservation, result(:reserve)
  end

  step :notify, MyApp.Checkout.SendConfirmation do
    argument :order_id, input(:order_id)
    argument :charge_id, result(:charge)
    argument :shipment, result(:ship)
  end

  return :notify
end

# 3. The Order resource makes the workflow durable.

defmodule MyApp.Order do
  use Ash.Resource,
    domain: MyApp.Sales,
    data_layer: AshPostgres.DataLayer,
    extensions: [AshDurableWorkflow]

  durable_workflow do
    reactor MyApp.Checkout.Reactor
    retention_policy {:destroy, after: {7, :days}}   # keep a week for support, then delete

    input :order_id, {:attr, :id}
    input :amount, {:attr, :total_cents}
  end

  # ... attributes (incl. :total_cents), actions ...
end

# 4. Kick it off when an order is placed.

AshDurableWorkflow.run_workflow(order)
```

**What durability buys you here:** if the node dies after `:charge` and `:reserve` but before
`:ship`, Oban re-runs the job and the worker resumes at `:ship` — the card is **not** charged
again and stock is **not** reserved again, because those steps already completed and their
results are in the checkpoint. The one nuance: a step that *fails* is retried, so it may run
more than once — hence the **idempotency keys** on the external calls, so a retried `:charge`
is a no-op at the payment provider rather than a second charge.

> Need to roll back completed steps on failure (e.g. refund a charge when shipping is
> permanently unavailable)? Reactor supports `compensate/4` and `undo/4` callbacks on a step —
> see the [Reactor docs](https://hexdocs.pm/reactor). Idempotency keys cover the common
> at-least-once case and are simpler; reach for compensation when you truly need rollback.

## Retention policies

`retention_policy` runs when a workflow completes:

| Policy         | Effect                                                              |
| -------------- | ------------------------------------------------------------------- |
| `:keep`        | Retain the record and its serialized state (full audit trail).      |
| `:clear_state` | Keep the record but nil out the heavy binary state. **(default)**   |
| `:destroy`     | Delete the checkpoint record entirely.                              |

### Deferred (time-based) retention

Defer `:clear_state`/`:destroy` instead of running it immediately, by giving an `after:`
delay. The completed checkpoint is kept, and a scheduled Oban job applies the action later.
`after:` follows Oban's `schedule_in` convention — seconds, or a `{count, unit}` tuple:

```elixir
durable_workflow do
  reactor MyApp.OrderReactor
  retention_policy {:destroy, after: {24, :hour}}     # keep a day for audit, then delete
  # retention_policy {:clear_state, after: 3600}      # seconds also work
end
```

A compile-time verifier validates the `after:` value (`:keep` cannot be deferred). The deferred
action targets that specific checkpoint and no-ops if the row was already removed or the
workflow re-ran.

### Global cleanup sweep

`AshDurableWorkflow.CleanupWorker` bulk-destroys completed checkpoints older than a cutoff —
independent of `retention_policy`, useful as a catch-all. Run it on a schedule via your Oban
cron plugin, or enqueue it directly:

```elixir
# Destroy checkpoints completed more than 7 days ago.
AshDurableWorkflow.CleanupWorker.schedule(7 * 24 * 60 * 60)
```

## Key modules

| Module                                      | Responsibility                                            |
| ------------------------------------------- | --------------------------------------------------------- |
| `AshDurableWorkflow`                        | The DSL extension + `run_workflow/2` entrypoint.          |
| `AshDurableWorkflow.Info`                   | Introspection of the `durable_workflow` configuration.    |
| `AshDurableWorkflow.Worker`                 | Oban worker: start/resume, input resolution, retention.   |
| `AshDurableWorkflow.Runner`                 | Drives the Reactor and checkpoints after each step.       |
| `AshDurableWorkflow.Storage.WorkflowState`  | The isolated checkpoint storage resource.                 |
| `AshDurableWorkflow.RetentionWorker`        | Applies a deferred (`after:`) retention action.           |
| `AshDurableWorkflow.CleanupWorker`          | Global time-based cleanup sweep.                          |

See [HLD.md](./HLD.md) for the high-level design and [implementation_plan.md](./implementation_plan.md)
for build status.
