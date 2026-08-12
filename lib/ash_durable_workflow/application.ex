defmodule AshDurableWorkflow.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    # Repo + Oban form the self-contained dev/test stack. The Oban config is
    # only set in this library's own config files, which are not evaluated when
    # it runs as a dependency — host apps bring their own repo and Oban.
    children =
      case Application.get_env(:ash_durable_workflow, Oban) do
        nil -> []
        oban_config -> [AshDurableWorkflow.Repo, {Oban, oban_config}]
      end

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: AshDurableWorkflow.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
