defmodule AshDurableWorkflow.Verifiers.ValidateRetentionPolicy do
  @moduledoc """
  Compile-time validation of the `durable_workflow` `retention_policy` option.

  The DSL schema already enforces the outer shape (a bare atom, or a
  `{:clear_state | :destroy, keyword}` tuple). This verifier validates the
  deferred form's `after:` value against Oban's `schedule_in` convention:

    * a positive integer number of seconds, or
    * a `{positive_integer, unit}` tuple where `unit` is one of
      `:second(s)`, `:minute(s)`, `:hour(s)`, `:day(s)`, `:week(s)`.
  """
  use Spark.Dsl.Verifier

  alias Spark.Dsl.Verifier

  @units ~w(second seconds minute minutes hour hours day days week weeks)a

  @impl true
  def verify(dsl) do
    case validate(Verifier.get_option(dsl, [:durable_workflow], :retention_policy)) do
      :ok ->
        :ok

      {:error, message} ->
        {:error,
         Spark.Error.DslError.exception(
           module: Verifier.get_persisted(dsl, :module),
           path: [:durable_workflow, :retention_policy],
           message: message
         )}
    end
  end

  @doc """
  Validate a `retention_policy` value. Returns `:ok` or `{:error, message}`.

  Exposed (rather than inlined in `verify/1`) so the rules can be unit-tested
  directly — Spark runs verifiers in the async parallel-checker phase, which is
  awkward to assert against via compilation.
  """
  @spec validate(term()) :: :ok | {:error, String.t()}
  def validate({action, opts}) when is_atom(action) and is_list(opts) do
    case Keyword.fetch(opts, :after) do
      {:ok, value} ->
        if valid_schedule_in?(value) do
          :ok
        else
          {:error,
           """
           Invalid `after:` value in retention_policy: #{inspect(value)}

           Expected an Oban `schedule_in` value: a positive integer number of \
           seconds, or a `{count, unit}` tuple where unit is one of: \
           #{Enum.map_join(@units, ", ", &inspect/1)}.

           For example: `after: {24, :hour}` or `after: 3600`.
           """}
        end

      :error ->
        {:error,
         """
         A deferred retention_policy (`{#{inspect(action)}, ...}`) requires an \
         `after:` option, e.g. `retention_policy {:destroy, after: {24, :hour}}`.
         """}
    end
  end

  def validate(action) when is_atom(action), do: :ok

  defp valid_schedule_in?(seconds) when is_integer(seconds) and seconds > 0, do: true
  defp valid_schedule_in?({count, unit}) when is_integer(count) and count > 0, do: unit in @units
  defp valid_schedule_in?(_), do: false
end
