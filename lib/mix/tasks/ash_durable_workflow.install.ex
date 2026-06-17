defmodule Mix.Tasks.AshDurableWorkflow.Install.Docs do
  @moduledoc false

  def short_doc, do: "Installs and configures AshDurableWorkflow in a host application"

  def example, do: "mix igniter.install ash_durable_workflow"

  def long_doc do
    """
    #{short_doc()}

    Sets up the durable workflow engine in a host application:

      * ensures `ash_postgres` and `oban` are installed (composing `oban.install`
        for Oban config, supervision, and migration);
      * adds the `:durable_workflow` Oban queue;
      * points the library's checkpoint storage at the host's repo
        (`config :ash_durable_workflow, :repo, MyApp.Repo`);
      * registers `AshDurableWorkflow.Domain` (which hosts the isolated
        `WorkflowState` storage) in the host's `:ash_domains`.

    After running, generate and run migrations:

        mix ash.codegen install_ash_durable_workflow
        mix ash.migrate

    ## Example

    ```bash
    #{example()}
    ```
    """
  end
end

if Code.ensure_loaded?(Igniter) do
  defmodule Mix.Tasks.AshDurableWorkflow.Install do
    @shortdoc "#{__MODULE__.Docs.short_doc()}"
    @moduledoc __MODULE__.Docs.long_doc()

    use Igniter.Mix.Task

    @queue :durable_workflow

    @impl Igniter.Mix.Task
    def info(_argv, _composing_task) do
      %Igniter.Mix.Task.Info{
        group: :ash,
        # Add the deps and run their installers when invoked via `igniter.install`.
        installs: [
          {:ash_postgres, "~> 2.0"},
          {:oban, "~> 2.0"}
        ],
        example: __MODULE__.Docs.example(),
        positional: [],
        # `oban.install` is composed explicitly in `igniter/1` (declared here so its
        # option schema merges in).
        composes: ["oban.install"],
        schema: [],
        defaults: [],
        aliases: []
      }
    end

    @impl Igniter.Mix.Task
    def igniter(igniter) do
      app_name = Igniter.Project.Application.app_name(igniter)
      {igniter, repo} = first_repo(igniter)

      igniter
      |> Igniter.Project.Formatter.import_dep(:ash_durable_workflow)
      # Full Oban setup (config + supervision + migration). Composed explicitly so
      # the base Oban config exists before we add our queue.
      |> Igniter.compose_task("oban.install", [])
      |> add_durable_workflow_queue(app_name)
      |> configure_repo(repo)
      |> register_domain(app_name)
      |> Igniter.add_notice("""
      AshDurableWorkflow installed.

      Next steps:
        1. Generate and run migrations (storage table + Oban):
             mix ash.codegen install_ash_durable_workflow && mix ash.migrate
        2. Add the extension to a resource:

             use Ash.Resource, extensions: [AshDurableWorkflow]

             durable_workflow do
               reactor MyApp.MyReactor
               input :id, {:attr, :id}
             end

        3. Start a workflow: AshDurableWorkflow.run_workflow(record)
      """)
    end

    # Add the `:durable_workflow` queue to the host's Oban config, creating the
    # `queues` key if `oban.install` hasn't populated it yet.
    defp add_durable_workflow_queue(igniter, app_name) do
      Igniter.Project.Config.configure(
        igniter,
        "config.exs",
        app_name,
        [Oban, :queues],
        [{@queue, 10}],
        updater: fn zipper ->
          Igniter.Code.Keyword.set_keyword_key(zipper, @queue, 10)
        end
      )
    end

    # The checkpoint storage reads its repo from `:ash_durable_workflow`'s env.
    defp configure_repo(igniter, nil), do: igniter

    defp configure_repo(igniter, repo) do
      Igniter.Project.Config.configure_new(
        igniter,
        "config.exs",
        :ash_durable_workflow,
        [:repo],
        repo
      )
    end

    defp register_domain(igniter, app_name) do
      Igniter.Project.Config.configure(
        igniter,
        "config.exs",
        app_name,
        [:ash_domains],
        [AshDurableWorkflow.Domain],
        updater: fn zipper ->
          Igniter.Code.List.prepend_new_to_list(zipper, AshDurableWorkflow.Domain)
        end
      )
    end

    defp first_repo(igniter) do
      case Igniter.Libs.Ecto.list_repos(igniter) do
        {igniter, [repo | _]} -> {igniter, repo}
        {igniter, _} -> {igniter, nil}
      end
    end
  end
end
