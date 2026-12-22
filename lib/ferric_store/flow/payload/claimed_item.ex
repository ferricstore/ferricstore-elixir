defmodule FerricStore.Flow.Payload.ClaimedItem do
  @moduledoc false

  # A claimed job as `FLOW.COMPLETE_MANY` and `FLOW.RELEASE_MANY` take it:
  # `[id, lease_token, fencing_token]`, with its partition second if it has one.

  alias FerricStore.Types

  import FerricStore.Protocol.ValueDomain, only: [is_signed_64_integer: 1]

  @keys ["id", "partition_key", "lease_token", "fencing_token"]

  defguardp is_text(value) when is_binary(value) and value != ""
  defguardp is_fence(value) when is_signed_64_integer(value) and value >= 0

  @spec encode(term()) :: {:ok, list()} | :error
  def encode(%{} = job) when map_size(job) <= 4 do
    with {:ok, normalized} <- Types.normalize_map_keys_result(job),
         [] <- Map.keys(normalized) -- @keys do
      encode_fields(Enum.map(@keys, &Map.get(normalized, &1)))
    else
      _invalid -> :error
    end
  end

  def encode({id, lease_token, fencing_token}),
    do: encode_fields([id, nil, lease_token, fencing_token])

  def encode({id, partition_key, lease_token, fencing_token}) when not is_nil(partition_key),
    do: encode_fields([id, partition_key, lease_token, fencing_token])

  def encode(_job), do: :error

  defp encode_fields([id, nil, lease_token, fencing_token])
       when is_text(id) and is_text(lease_token) and is_fence(fencing_token),
       do: {:ok, [id, lease_token, fencing_token]}

  defp encode_fields([id, partition_key, lease_token, fencing_token] = item)
       when is_text(id) and is_text(partition_key) and is_text(lease_token) and
              is_fence(fencing_token),
       do: {:ok, item}

  defp encode_fields(_invalid), do: :error
end
