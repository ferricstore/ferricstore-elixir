defmodule FerricStore.Flow.ChildResult do
  @moduledoc """
  How one child of a Flow ended. It comes in the `children` of a
  `FerricStore.Flow.ChildGroupResults`.
  """

  defstruct [:id, :partition_key, :status, :result, :error]

  @typedoc """
  One child.

    * `:id` - the id of the child.
    * `:partition_key` - the partition that the child is in, or `nil`.
    * `:status` - `"running"` until it ends, also while it still waits for a worker; then
      `"completed"`, `"failed"` or `"cancelled"`.
    * `:result` - what it was completed with, decoded, or `nil`.
    * `:error` - what it failed with, decoded, or `nil`.
  """
  @type t :: %__MODULE__{
          id: binary(),
          partition_key: binary() | nil,
          status: binary(),
          result: term(),
          error: term()
        }
end
