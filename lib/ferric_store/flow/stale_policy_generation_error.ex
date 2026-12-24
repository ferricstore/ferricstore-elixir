defmodule FerricStore.Flow.StalePolicyGenerationError do
  @moduledoc """
  Says that somebody changed a policy since you read it.

  `FerricStore.Flow.policy_set/3` returns it when `:expected_generation` is not the current
  one. Nothing was changed. Read the policy again and decide anew; the SDK never repeats the
  call by itself.

      policy = FerricStore.Flow.policy_get(client, "payment")

      case FerricStore.Flow.policy_set(client, "payment",
             max_releases: 10,
             expected_generation: policy.generation
           ) do
        %FerricStore.Flow.PolicySnapshot{} = changed -> {:ok, changed}
        {:error, %FerricStore.Flow.StalePolicyGenerationError{}} -> :somebody_was_faster
        {:error, error} -> raise error
      end
  """

  defexception message: "ERR stale flow policy generation",
               expected_generation: nil,
               raw: nil

  @typedoc """
  A policy change that came too late.

    * `:expected_generation` - the generation that you gave.
    * `:message` - what the server said.
    * `:raw` - all that the server sent.
  """
  @type t :: %__MODULE__{
          message: binary(),
          expected_generation: non_neg_integer() | nil,
          raw: term()
        }
end
