defmodule Mix.Tasks.AshDurableWorkflow.InstallTest do
  use ExUnit.Case, async: true

  import Igniter.Test

  @repo """
  defmodule Test.Repo do
    use AshPostgres.Repo, otp_app: :test
  end
  """

  defp config_content(igniter) do
    igniter.rewrite
    |> Rewrite.source!("config/config.exs")
    |> Rewrite.Source.get(:content)
  end

  describe "info/2" do
    test "installs ash_postgres + oban and composes oban.install" do
      info = Mix.Tasks.AshDurableWorkflow.Install.info([], nil)

      install_names = Enum.map(info.installs, fn {dep, _} -> dep end)
      assert :ash_postgres in install_names
      assert :oban in install_names
      assert "oban.install" in info.composes
    end
  end

  describe "igniter/1" do
    setup do
      igniter =
        test_project(files: %{"lib/test/repo.ex" => @repo})
        |> Igniter.compose_task("ash_durable_workflow.install", [])

      %{igniter: igniter, config: config_content(igniter)}
    end

    test "sets up Oban with both the default and :durable_workflow queues", %{config: config} do
      assert config =~ "Oban"
      assert config =~ "durable_workflow: 10"
      # oban.install's default queue is preserved.
      assert config =~ "default: 10"
    end

    test "points the checkpoint storage at the host repo", %{config: config} do
      assert config =~ "config :ash_durable_workflow"
      assert config =~ "repo: Test.Repo"
    end

    test "registers the library domain in the host's :ash_domains", %{config: config} do
      assert config =~ "ash_domains: [AshDurableWorkflow.Domain]"
    end

    test "emits a next-steps notice", %{igniter: igniter} do
      assert_has_notice(igniter, fn notice -> notice =~ "AshDurableWorkflow installed" end)
    end
  end
end
