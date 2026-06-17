defmodule AshDurableWorkflow.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      AshDurableWorkflow.Repo,
      {Oban, Application.fetch_env!(:ash_durable_workflow, Oban)}
    ]

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: AshDurableWorkflow.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
