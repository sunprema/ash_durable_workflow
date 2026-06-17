# Implementation Plan: AshDurableWorkflow

Tracking document for building the durable workflow engine. Check items off as
they land. See [HLD.md](./HLD.md) for the original design and [CLAUDE.md](./CLAUDE.md)
for requirements.

> **Status legend:** `[ ]` not started · `[~]` in progress · `[x]` done

---

## Current state of the repo (baseline)

- `lib/` is unmodified `mix new` boilerplate (`hello/0` stub, empty supervisor).
- No engine code exists yet: no storage resource, DSL, middleware, worker, or installer.
- Dependency stack is in place in `mix.exs`: `ash ~> 3.0`, `ash_postgres ~> 2.0`,
  `reactor ~> 1.0.2`, `spark ~> 2.7`, `oban ~> 2.17`, `igniter ~> 0.6`.

---

## Corrections to the HLD (verified against `deps/reactor`)

The HLD's reference implementation makes API assumptions that are **wrong**. The plan
below reflects Reactor's actual API:

| HLD assumption | Reality (verified in `deps/reactor`) |
|---|---|
| `@behaviour Reactor.Persistence` with `checkpoint/2` | **No such behaviour exists.** Persistence hooks go through `Reactor.Middleware`. |
| `Reactor.resume(state, inputs, ctx, ...)` | **No `resume/4`.** Resuming = calling `Reactor.run/4` again on a `:halted` reactor struct (the `run/4` guard accepts `state in [:pending, :halted]`). |
| Checkpoint receives the full `reactor` struct per step | The middleware `event/3` callback receives `(step_event, step, context)` — **not** the reactor struct. The full struct is only handed back by `Reactor.run/4` when it returns `{:halted, t}`. |

**Key implications:**
- `Reactor.run/4` returns `{:ok, result}` \| `{:ok, result, t}` \| `{:error, any}` \| `{:halted, t}`.
- The reactor struct carries a `state` field (`:pending` → `:halted`/complete). The serialized `:halted` struct **is** the checkpoint.
- Open design question (see Phase 2): how to force a checkpoint *after every step*. Candidate: drive the reactor with `max_iterations: 1` in a loop, persisting the `{:halted, t}` struct between iterations, vs. relying on natural halts. Needs a spike.

---

## Phase 0 — Project hygiene
- [x] Replace `lib/ash_durable_workflow.ex` `hello/0` stub with a real moduledoc.
- [ ] Write `README.md` (currently `TODO: Add description`). _(deferred to Phase 7)_
- [x] Decide test DB strategy: Postgres `AshDurableWorkflow.Repo` + Ecto SQL Sandbox
      (`DataCase`), config in `config/{config,dev,test,prod}.exs`. Oban config deferred to Phase 3.

## Phase 1 — Storage resource
- [x] Implement `AshDurableWorkflow.Storage.WorkflowState` (Ash resource, `AshPostgres.DataLayer`).
  - Attributes: `resource :string`, `resource_id :uuid`, `reactor_module :atom`, `state :binary`,
    `status :atom` (one_of pending/running/halted/completed/failed) + timestamps.
  - Actions: `create_state`, `checkpoint`, `clear_state`, `:read`, `:destroy` + code interface.
  - Index on `(resource, resource_id)` for fast lookup.
- [x] Generate migration via `mix ash.codegen create_workflow_states`.
- [x] Unit tests for create / checkpoint / clear_state / destroy round-trips (6 tests, passing).

## Phase 2 — Reactor persistence integration (highest risk — spike first)
- [x] **Spike (DONE — `max_iterations: 1` strategy validated).** Findings:
  - `Reactor.run(reactor, inputs, ctx, max_iterations: 1, async?: false)` runs exactly
    one step then returns `{:halted, reactor}`. No user-step cooperation needed.
  - `{:halt, value}` from a step is NOT "pause & re-run" — it drops the step and stores
    `value` as its result. So we rely on `max_iterations`, not user halts.
  - The halted struct (incl. its `Multigraph` plan) survives `term_to_binary`/`binary_to_term`;
    re-running on the restored struct resumes exactly, each step running **once** (idempotent).
  - **Decision:** Worker drives the reactor one iteration at a time, persisting the
    `{:halted, t}` blob after each iteration. `async?: false` is required (no in-flight
    tasks to serialize).
- [x] ~~Implement `AshDurableWorkflow.Middleware`~~ — **dropped.** The status-only
      middleware from the HLD is redundant: the Runner sets `:halted`/`:completed`/`:failed`
      directly during its checkpoint loop. Revisit only if we need per-step observability hooks.
- [x] Implement run/resume driver: `AshDurableWorkflow.Runner.run/4` drives
      `Reactor.run(..., max_iterations: 1, async?: false)`, persisting the `{:halted, t}` blob
      to `WorkflowState` after each iteration; resumes from the stored blob if present.
- [x] Tests: `test/runner_test.exs` — completes end-to-end, persists checkpoints, and resumes
      from a persisted checkpoint **without re-running** completed steps (idempotency proven via
      per-step counter: `%{a: 1, b: 1, c: 1}`). 3 tests passing.

## Phase 3 — Oban worker engine
- [x] Implement `AshDurableWorkflow.Worker` (`use Oban.Worker`): start-vs-resume logic.
  - `find_or_create_state/3` resumes an existing `:pending`/`:halted` row, else creates one.
  - `String.to_existing_atom/1` for the resource module (avoid atom-leak).
- [x] Retries/backoff wired to the checkpoint: on `{:error, _}` the worker returns the error so
      Oban retries; the next attempt finds the `:halted` checkpoint and resumes (proven by test).
- [x] Oban set up: config (`config/{config,test}.exs`), supervised in `Application`, schema
      migration (`20260526190000_add_oban.exs`, Oban v14).
- [x] Tests (`test/worker_test.exs`): completes resolving inputs from the record; extra inputs
      override DSL inputs; resumes an existing checkpoint without creating a duplicate row.
- _Deviation from HLD: enqueue is explicit via `AshDurableWorkflow.run_workflow/2` (a plain
  Oban worker, matching HLD §4) rather than a transformer-injected trigger._

## Phase 4 — Spark DSL extension
- [x] Implement the `AshDurableWorkflow` extension with the `durable_workflow` section
      (`reactor`, `queue`, `retention_policy`, `max_attempts`) + `input` entity
      (`{:attr, field}` / `{:value, term}` sources). `AshDurableWorkflow.Info` for introspection.
- [x] Verified `use Spark.Dsl.Extension, sections: [...]` wiring against real Spark (also fixed
      the `__spark_metadata__` entity-struct requirement).
- [x] Tests: `TestSupport.Order/OrderKeep/OrderDestroy` consumer resources use the DSL and compile;
      worker drives them end-to-end.
- _Dropped `trigger_action` and the `SetupDurableWorkflow` transformer (tied to the trigger-injection
  approach we didn't take). A verifier checking `input` sources reference real attributes is a
  possible future hardening — not yet added._

## Phase 5 — Retention policies
- [x] `:keep`, `:clear_state`, `:destroy` applied on successful completion (in the Worker).
- [x] **Deferred (time-based) retention policy**: `retention_policy {:destroy | :clear_state,
      after: schedule_in}` keeps the completed checkpoint and enqueues `AshDurableWorkflow.RetentionWorker`
      with Oban's `schedule_in` (seconds or `{count, unit}`) to apply the action later (per-row, no-ops
      if gone). `Info.retention/1` normalizes to `{action, schedule_in | nil}`.
- [x] **Compile-time verifier** (`Verifiers.ValidateRetentionPolicy`) validates the `after:` value
      against Oban's `schedule_in` convention; rejects `:keep` deferral and bad units. Logic exposed
      as `validate/1` for direct unit testing (Spark runs verifiers in the async parallel-checker phase).
- [x] Global sweep: `AshDurableWorkflow.CleanupWorker` bulk-destroys completed checkpoints older than a
      cutoff (`completed_before` read action + `destroy_completed_before/1` + `schedule/1`).
- [x] Tests (`test/retention_test.exs`, 12): all three immediate policies; deferred retention schedules
      a delayed job (~1h, correct args) and `RetentionWorker` applies/relays no-op; verifier `validate/1`
      accepts/rejects; global cleanup sweep.

## Phase 6 — Igniter installer
- [x] `mix igniter.install ash_durable_workflow` (`Mix.Tasks.AshDurableWorkflow.Install`):
      installs `ash_postgres` + `oban`, **composes `oban.install`** (the engine uses plain Oban),
      **adds the `:durable_workflow` queue**, configures the host repo
      (`config :ash_durable_workflow, :repo, MyApp.Repo`), registers `AshDurableWorkflow.Domain`
      in the host's `:ash_domains`, and emits a next-steps notice.
- [x] Made the storage repo host-configurable via `Application.compile_env(:ash_durable_workflow,
      :repo, AshDurableWorkflow.Repo)` (default preserves self-contained behavior).
- [x] Tests (`test/install_test.exs`, 5 tests via `Igniter.Test`, with an injected repo so
      `oban.install` succeeds): `info/2` declares deps/composes; `igniter/1` sets up both Oban
      queues, points storage at the host repo, registers the domain, and emits the notice.
- [x] Removed the unused `ash_oban` dependency — the engine uses plain `Oban.Worker`.

## Phase 7 — Docs & polish
- [x] End-to-end example + architecture diagram + retention table in `README.md`.
- [x] Moduledocs across public modules.
- [x] `mix dialyzer` clean (added `:mix` to `plt_add_apps`; 0 errors).

---

## Status: all phases (0–7) complete — 20 tests passing, dialyzer clean.

## Open questions / risks
- ~~Per-step checkpoint granularity~~ — **resolved** (Phase 2 spike: `max_iterations: 1`).
- ~~Idempotency of steps on resume~~ — **resolved** (proven: each step runs at most once).
- ~~Storage repo resolution for a library-owned resource~~ — **resolved** (compile-env-configurable).
- **Async steps**: the engine forces `async?: false`. Reactors that rely on async fan-out won't
  parallelize under durable execution. Documented; revisit if needed.
- **DSL `input` validation**: no verifier yet that `{:attr, field}` references a real attribute —
  a bad source fails at runtime (`KeyError`) rather than compile time. Future hardening (the
  verifier mechanism now exists — see `Verifiers.ValidateRetentionPolicy` — so this is a small add).
- **Oban cron wiring** for `CleanupWorker` is left to the host's Oban config (not auto-installed).
- **Real consumer-app integration test** of the Igniter installer (with a Postgres repo present)
  is not covered — only the in-memory `Igniter.Test` path is.
