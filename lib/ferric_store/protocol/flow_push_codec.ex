defmodule FerricStore.Protocol.FlowPushCodec do
  @moduledoc false

  alias FerricStore.Protocol.FlowCompleteBatchCodec

  @complete_and_claim_opcode 0x025C
  @subscribe_opcode 0x025D
  @credit_opcode 0x025E
  @unsubscribe_opcode 0x025F
  @batch_opcode 0x0260

  @claim_tag 0x91
  @complete_and_claim_tag 0x9F
  @subscribe_tag 0xA1
  @credit_tag 0xA2
  @unsubscribe_tag 0xA3

  @min_i64 -9_223_372_036_854_775_808
  @max_i64 9_223_372_036_854_775_807
  @max_u32 0xFFFF_FFFF
  @max_u64 0xFFFF_FFFF_FFFF_FFFF

  @claim_keys MapSet.new([
                "type",
                "state",
                "worker",
                "lease_ms",
                "limit",
                "partition_key",
                "partition_keys",
                "return",
                "block_ms",
                "reclaim_expired",
                "reclaim_ratio",
                "priority"
              ])

  def complete_and_claim_opcode, do: @complete_and_claim_opcode
  def subscribe_opcode, do: @subscribe_opcode
  def credit_opcode, do: @credit_opcode
  def unsubscribe_opcode, do: @unsubscribe_opcode
  def batch_opcode, do: @batch_opcode

  @spec complete_and_claim_payload(map(), map()) :: {:ok, binary()} | :error
  def complete_and_claim_payload(complete_payload, claim_payload)
      when is_map(complete_payload) and is_map(claim_payload) do
    with {:ok, complete_iodata} <- FlowCompleteBatchCodec.iodata_payload(complete_payload),
         {:ok, claim_iodata} <- claim_due_iodata(claim_payload) do
      {:ok, IO.iodata_to_binary([<<@complete_and_claim_tag>>, complete_iodata, claim_iodata])}
    end
  end

  def complete_and_claim_payload(_complete_payload, _claim_payload), do: :error

  @spec subscribe_payload(pos_integer(), non_neg_integer(), pos_integer(), map()) ::
          {:ok, binary()} | :error
  def subscribe_payload(subscription_id, initial_credits, max_batch, claim_payload)
      when is_map(claim_payload) do
    with :ok <- valid_sub_id(subscription_id),
         :ok <- valid_u32(initial_credits),
         :ok <- valid_pos_u32(max_batch),
         claim = claim_payload |> Map.put("limit", max_batch) |> Map.put_new("block_ms", -1),
         {:ok, claim_iodata} <- claim_due_iodata(claim) do
      header = <<@subscribe_tag, subscription_id::64, initial_credits::32, max_batch::32>>
      {:ok, IO.iodata_to_binary([header, claim_iodata])}
    end
  end

  def subscribe_payload(_sub_id, _credits, _max_batch, _claim_payload), do: :error

  defp valid_sub_id(id) when is_integer(id) and id > 0 and id <= @max_u64, do: :ok
  defp valid_sub_id(_id), do: :error

  defp valid_u32(value) when is_integer(value) and value >= 0 and value <= @max_u32, do: :ok
  defp valid_u32(_value), do: :error

  defp valid_pos_u32(value) when is_integer(value) and value > 0 and value <= @max_u32, do: :ok
  defp valid_pos_u32(_value), do: :error

  @spec credit_payload(pos_integer(), non_neg_integer()) :: {:ok, binary()} | :error
  def credit_payload(subscription_id, grant_credits)
      when is_integer(subscription_id) and subscription_id > 0 and subscription_id <= @max_u64 and
             is_integer(grant_credits) and grant_credits >= 0 and grant_credits <= @max_u32 do
    {:ok, <<@credit_tag, subscription_id::64, grant_credits::32>>}
  end

  def credit_payload(_sub_id, _grant_credits), do: :error

  @spec unsubscribe_payload(pos_integer()) :: {:ok, binary()} | :error
  def unsubscribe_payload(subscription_id)
      when is_integer(subscription_id) and subscription_id > 0 and subscription_id <= @max_u64 do
    {:ok, <<@unsubscribe_tag, subscription_id::64>>}
  end

  def unsubscribe_payload(_sub_id), do: :error

  @spec claim_due_iodata(map()) :: {:ok, iodata()} | :error
  def claim_due_iodata(%{"type" => type, "worker" => worker} = payload)
      when is_binary(type) and is_binary(worker) do
    with :ok <- allowed_claim_keys(payload),
         {:ok, state} <- optional_binary_value(Map.get(payload, "state")),
         {:ok, lease_ms} <- signed_64(Map.get(payload, "lease_ms", 30_000)),
         {:ok, limit} <- signed_64(Map.get(payload, "limit", 1)),
         {:ok, block_ms} <- signed_64(Map.get(payload, "block_ms", -1)),
         {:ok, reclaim_expired} <- bool_byte(Map.get(payload, "reclaim_expired", false)),
         {:ok, reclaim_ratio} <- signed_64(Map.get(payload, "reclaim_ratio", 25)),
         {:ok, priority} <- optional_priority(Map.get(payload, "priority")),
         {:ok, return_mode} <- return_mode(Map.get(payload, "return")),
         {:ok, partition_iodata} <- encode_partitions(payload) do
      {:ok,
       [
         <<@claim_tag>>,
         bin(type),
         optional_bin(state),
         bin(worker),
         <<lease_ms::signed-64, limit::signed-64, block_ms::signed-64, reclaim_expired::8,
           reclaim_ratio::signed-64, priority::signed-64, return_mode::8>>,
         partition_iodata
       ]}
    end
  end

  def claim_due_iodata(_payload), do: :error

  defp allowed_claim_keys(payload) do
    has_both = Map.has_key?(payload, "partition_key") and Map.has_key?(payload, "partition_keys")

    if not has_both and Enum.all?(Map.keys(payload), &MapSet.member?(@claim_keys, &1)),
      do: :ok,
      else: :error
  end

  defp encode_partitions(%{"partition_key" => key}) when is_binary(key),
    do: {:ok, [<<1>>, bin(key)]}

  defp encode_partitions(%{"partition_key" => nil}), do: {:ok, <<0>>}
  defp encode_partitions(%{"partition_key" => _other}), do: :error

  defp encode_partitions(%{"partition_keys" => keys}) when is_list(keys) and keys != [] do
    if Enum.all?(keys, &is_binary/1) do
      {:ok, [<<2, length(keys)::32>>, Enum.map(keys, &bin/1)]}
    else
      :error
    end
  end

  defp encode_partitions(%{"partition_keys" => nil}), do: {:ok, <<0>>}
  defp encode_partitions(%{"partition_keys" => _other}), do: :error
  defp encode_partitions(_payload), do: {:ok, <<0>>}

  defp return_mode(nil), do: {:ok, 1}
  defp return_mode(v) when v in ["RECORDS", "records"], do: :error
  defp return_mode(v) when v in ["JOBS_COMPACT", "jobs_compact"], do: {:ok, 1}
  defp return_mode(v) when v in ["JOBS_COMPACT_STATE", "jobs_compact_state"], do: {:ok, 2}

  defp return_mode(v)
       when v in [
              "JOBS_COMPACT_ATTRS",
              "jobs_compact_attrs",
              "JOBS_COMPACT_ATTRIBUTES",
              "jobs_compact_attributes"
            ],
       do: {:ok, 3}

  defp return_mode(v)
       when v in [
              "JOBS_COMPACT_STATE_ATTRS",
              "jobs_compact_state_attrs",
              "JOBS_COMPACT_STATE_ATTRIBUTES",
              "jobs_compact_state_attributes"
            ],
       do: {:ok, 4}

  defp return_mode(_other), do: :error

  defp bool_byte(false), do: {:ok, 0}
  defp bool_byte(true), do: {:ok, 1}
  defp bool_byte(nil), do: {:ok, 0}
  defp bool_byte(_other), do: :error

  defp optional_priority(nil), do: {:ok, @min_i64}
  defp optional_priority(value), do: signed_64(value)

  defp signed_64(value) when is_integer(value) and value >= @min_i64 and value <= @max_i64,
    do: {:ok, value}

  defp signed_64(_value), do: :error

  defp optional_binary_value(nil), do: {:ok, nil}
  defp optional_binary_value(value) when is_binary(value), do: {:ok, value}
  defp optional_binary_value(_value), do: :error

  defp bin(value), do: [<<byte_size(value)::32>>, value]
  defp optional_bin(nil), do: <<0xFFFF_FFFF::32>>
  defp optional_bin(value), do: bin(value)
end
