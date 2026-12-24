defmodule FerricStore.Flow.DurableMutationOutcomeUnknownError do
  @moduledoc """
  Says that nobody can tell whether a step was stored.

  `FerricStore.Flow.advance/3` and `FerricStore.Flow.step/3` return it when the connection
  broke at the wrong moment: the Flow may have moved, or not. The SDK does not repeat the
  call.

  Stop working on this job, and do not use its tokens again. When the lease runs out, the
  next claim gives the Flow in the state that it reached. A step that was stored gives its
  result back then, and is not run again.

      [job] = FerricStore.Workflow.claim(workflow, "paid")

      case FerricStore.Workflow.advance(workflow, job, to_state: "packed") do
        %{"run_state" => "packed"} = job -> {:ok, job}
        {:error, %FerricStore.Flow.DurableMutationOutcomeUnknownError{}} -> :claim_it_again_later
        {:error, error} -> raise error
      end
  """

  defexception [:operation, :cause, message: "durable workflow mutation outcome is unknown"]

  @typedoc """
  A write whose outcome is not known.

    * `:operation` - what was tried: `:flow_step_continue`.
    * `:cause` - the exception that says what went wrong with the connection.
    * `:message` - the same for people.
  """
  @type t :: %__MODULE__{
          operation: :flow_step_continue,
          cause: Exception.t(),
          message: binary()
        }

  @impl true
  def exception(opts) do
    operation = Keyword.fetch!(opts, :operation)
    cause = Keyword.fetch!(opts, :cause)

    %__MODULE__{
      operation: operation,
      cause: cause,
      message:
        "#{operation} outcome is unknown; recover with a fresh claim instead of retrying the stale mutation"
    }
  end
end
