defmodule AshDurableWorkflow do
  @moduledoc """
  A declarative, durable workflow engine for Ash applications.

  Bridges `Ash.Reactor` and Oban so that workflows survive application restarts
  and node crashes by checkpointing Reactor state to a dedicated, library-managed
  table after each step.

  ## Usage

  Add the extension to a resource and declare a workflow:

      defmodule MyApp.Order do
        use Ash.Resource,
          domain: MyApp.Sales,
          data_layer: AshPostgres.DataLayer,
          extensions: [AshDurableWorkflow]

        durable_workflow do
          reactor MyApp.OrderReactor
          retention_policy :clear_state
          input :order_id, {:attr, :id}
        end

        # ... attributes, actions ...
      end

  Then start (or resume) a workflow for a record:

      AshDurableWorkflow.run_workflow(order, %{coupon: "SAVE10"})

  This enqueues an Oban job. The job runs the Reactor one step at a time, persists
  a checkpoint after each step (see `AshDurableWorkflow.Runner`), and — if the
  process crashes — Oban retries, resuming from the last checkpoint rather than
  restarting. On success the configured `retention_policy` is applied.

  See `AshDurableWorkflow.Storage.WorkflowState` for checkpoint storage and
  `HLD.md` for the high-level design.
  """

  @input %Spark.Dsl.Entity{
    name: :input,
    describe: "Map a Reactor input to a record attribute or a static value.",
    target: AshDurableWorkflow.Dsl.Input,
    args: [:name, :source],
    schema: [
      name: [type: :atom, required: true, doc: "The Reactor input name."],
      source: [
        type: :any,
        required: true,
        doc: "`{:attr, :field}` or `{:value, term}`."
      ]
    ]
  }

  @durable_workflow %Spark.Dsl.Section{
    name: :durable_workflow,
    describe: "Configure a durable Reactor workflow for this resource.",
    schema: [
      reactor: [
        type: {:or, [:module, {:one_of, [:runtime]}]},
        required: true,
        doc: """
        The `Reactor` module to run durably.

        `:runtime` instead of a module says the reactor is chosen per run and
        supplied to `run_workflow/3` — the shape a router or dispatcher needs,
        where the record decides which workflow it is. A resource declaring
        `:runtime` must be given a `reactor:`; a run without one is an error
        rather than a fallback, because there is nothing sensible to fall back
        to.

        Still required, and deliberately: making the option optional would
        turn a typo'd resource into a runtime failure, where today it does not
        compile. Saying `:runtime` is a decision someone made on purpose.
        """
      ],
      queue: [
        type: :atom,
        default: :durable_workflow,
        doc: "The Oban queue the workflow job runs in."
      ],
      retention_policy: [
        type:
          {:or,
           [
             {:one_of, [:keep, :clear_state, :destroy]},
             {:tuple, [{:one_of, [:clear_state, :destroy]}, :keyword_list]}
           ]},
        default: :clear_state,
        doc: """
        What to do with the checkpoint record on successful completion.

        A bare atom applies immediately: `:keep`, `:clear_state`, or `:destroy`.

        A `{action, after: schedule_in}` tuple defers the action. `schedule_in`
        uses Oban's convention — seconds as a positive integer, or a
        `{count, unit}` tuple (e.g. `{24, :hour}`). For example:

            retention_policy {:destroy, after: {24, :hour}}
            retention_policy {:clear_state, after: 3600}
        """
      ],
      max_attempts: [
        type: :pos_integer,
        default: 3,
        doc: "How many times Oban will attempt the workflow job."
      ]
    ],
    entities: [@input]
  }

  use Spark.Dsl.Extension,
    sections: [@durable_workflow],
    verifiers: [AshDurableWorkflow.Verifiers.ValidateRetentionPolicy]

  @doc """
  Enqueue an Oban job that runs (or resumes) the durable workflow for `record`.

  `extra_inputs` are merged over the DSL-derived inputs and take precedence.
  Returns the result of `Oban.insert/1`.

  ## Options

  - `:reactor` — the Reactor module to run, overriding the resource's
    declaration. Required when the resource declares `reactor :runtime`.

  A runtime reactor is what a **router** needs: one resource whose records each
  decide which workflow they are, chosen after the record exists rather than
  when the module compiled. The module name travels in the Oban job's args, so
  a retry resumes the same workflow — Oban replays the same job, and the reactor
  is part of it.

      AshDurableWorkflow.run_workflow(document, %{}, reactor: routed_flow)

  The name is resolved with `String.to_existing_atom/1` on the way back, so a
  job cannot mint module atoms from its arguments.
  """
  @spec run_workflow(Ash.Resource.record(), map(), keyword()) ::
          {:ok, Oban.Job.t()} | {:error, Ecto.Changeset.t() | term()}
  def run_workflow(record, extra_inputs \\ %{}, opts \\ []) do
    resource = record.__struct__

    %{
      "resource" => Atom.to_string(resource),
      "resource_id" => record.id,
      "reactor" => opts[:reactor] && Atom.to_string(opts[:reactor]),
      "inputs" => stringify_keys(extra_inputs)
    }
    |> AshDurableWorkflow.Worker.new(
      queue: AshDurableWorkflow.Info.queue(resource),
      max_attempts: AshDurableWorkflow.Info.max_attempts(resource)
    )
    |> Oban.insert()
  end

  defp stringify_keys(map) do
    Map.new(map, fn {key, value} -> {to_string(key), value} end)
  end
end
