defmodule FerricStore.Flow.QueryIndexServices do
  @moduledoc """
  Whether the parts of the server that keep the indexes run. Part of a
  `FerricStore.Flow.QueryIndexStatus`.
  """

  @enforce_keys [:registry, :lifecycle_worker, :statistics_store, :statistics_worker, :raw]
  defstruct @enforce_keys

  @typedoc """
  The state of each part; all are `"ready"` on a healthy server.

    * `:registry` - the list of indexes.
    * `:lifecycle_worker` - builds and removes indexes.
    * `:statistics_store` - keeps the numbers that plans rest on.
    * `:statistics_worker` - collects them.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          registry: binary(),
          lifecycle_worker: binary(),
          statistics_store: binary(),
          statistics_worker: binary(),
          raw: map()
        }
end
