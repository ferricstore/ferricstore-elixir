defmodule FerricStore.Flow.ChildGroupResults do
  @moduledoc """
  What came of the children that a Flow waited for. `FerricStore.Workflow.child_results/3`
  and `FerricStore.Flow.Children.child_results/3` return it.
  """

  defstruct [:group_id, :wait, :resolved, summary: %{}, children: []]

  @typedoc """
  A group of children.

    * `:group_id` - the name of the group, `"default"` unless you gave one.
    * `:wait` - what the parent waits for: `"all"`, `"any"` or `"none"`.
    * `:resolved` - `nil` while the parent waits, then `"success"` or `"failure"`: which way
      it went.
    * `:summary` - how many children there are, and how many are completed, failed and
      cancelled: a map with `:total`, `:completed`, `:failed` and `:cancelled`.
    * `:children` - a `FerricStore.Flow.ChildResult` for each, in the order of their ids.
  """
  @type t :: %__MODULE__{
          group_id: binary(),
          wait: binary(),
          resolved: binary() | nil,
          summary: %{
            total: non_neg_integer(),
            completed: non_neg_integer(),
            failed: non_neg_integer(),
            cancelled: non_neg_integer()
          },
          children: [FerricStore.Flow.ChildResult.t()]
        }
end
