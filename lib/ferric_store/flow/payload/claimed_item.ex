defmodule FerricStore.Flow.Payload.ClaimedItem do
  @moduledoc false

  # A claimed job as `FLOW.COMPLETE_MANY` and `FLOW.RELEASE_MANY` take it:
  # `[id, lease_token, fencing_token]`, with its partition second if it has one.

  alias FerricStore.Types

  import FerricStore.Protocol.ValueDomain, only: [is_signed_64_integer: 1]

  @keys ["id", "partition_key", "lease_token", "fencing_token"]
  @allowed_keys MapSet.new(~w(
    id type state version priority partition_key payload_ref result_ref error_ref
    payload result error created_at_ms updated_at_ms next_run_at_ms lease_deadline_ms
    lease_owner lease_token fencing_token attempts releases history_max_events
    history_hot_max_events child_groups parent_flow_id parent_partition_key
    root_flow_id correlation_id terminal_retention_until_ms ttl_ms retention_ttl_ms
    run_state value_refs values payload_omitted payload_size result_omitted result_size
    error_omitted error_size max_attempts max_active_ms attributes state_meta
    indexed_attributes indexed_state_meta rewound_to_event_id event_id fields
    created_at updated_at next_run_at lease_deadline worker reclaimed partition
    fork_group fork_arm
  ))
  @max_allowed_keys MapSet.size(@allowed_keys)

  defguardp is_text(value) when is_binary(value) and value != ""
  defguardp is_fence(value) when is_signed_64_integer(value) and value >= 0

  @spec encode(term()) :: {:ok, list()} | :error
  def encode(%{} = job) when map_size(job) <= @max_allowed_keys do
    with {:ok, normalized} <- Types.normalize_map_keys_result(job),
         true <- Enum.all?(Map.keys(normalized), &MapSet.member?(@allowed_keys, &1)) do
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
