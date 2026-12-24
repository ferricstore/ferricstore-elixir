defmodule FerricStore.AsyncRequest do
  @moduledoc """
  The handle of a request that was sent without waiting for its answer.

  `FerricStore.async_pipeline/3` and `FerricStore.async_native/4` return one. Give it to
  `FerricStore.await/2`, `FerricStore.yield/2` or `FerricStore.cancel_async/1`, and do
  not look into it: its fields belong to the client.

      requests =
        for sku <- ["mug", "cup"] do
          FerricStore.async_native(client, :get, %{"key" => "price:" <> sku})
        end

      [_mug, _cup] = Enum.map(requests, &FerricStore.await/1)

  Only the process that sent the request can wait for it.
  """

  @enforce_keys [:client, :source, :ref, :owner]
  defstruct [:client, :source, :ref, :owner]

  @typedoc """
  A request under way: the `:client` it went to, the `:source` process that sends the
  answer, the `:ref` of that answer, and the `:owner` who may wait for it.
  """
  @type t :: %__MODULE__{client: pid(), source: pid(), ref: reference(), owner: pid()}
end
