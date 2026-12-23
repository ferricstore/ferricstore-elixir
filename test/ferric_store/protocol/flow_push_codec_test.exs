defmodule FerricStore.Protocol.FlowPushCodecTest do
  use ExUnit.Case, async: true

  alias FerricStore.Flow.PushOptions
  alias FerricStore.Protocol

  alias FerricStore.Protocol.{
    CompactFlowPushDecoder,
    FlowClaimPartitionsCodec,
    FlowPushCodec,
    ResponseDecoder
  }

  alias FerricStore.SDK.Native.ServerResponseCodecs
  alias FerricStore.Transport.ServerFramePolicy

  test "encodes FLOW.COMPLETE_AND_CLAIM (0x9F) with embedded complete_many and claim_due" do
    complete = %{
      "items" => [["job-1", "p1", "lease-1", 7]],
      "now_ms" => 1_700_000_000_000,
      "independent" => true,
      "return" => "OK_ON_SUCCESS"
    }

    claim = %{
      "type" => "email",
      "worker" => "w1",
      "lease_ms" => 30_000,
      "limit" => 4,
      "return" => "JOBS_COMPACT",
      "partition_key" => "p1"
    }

    assert {:ok, <<0x9F, 0x93, rest::binary>>} =
             FlowPushCodec.complete_and_claim_payload(complete, claim)

    # Confirm embedded 0x91 claim_due tail appears after the complete section
    assert :binary.match(rest, <<0x91, 5::32, "email">>) != :nomatch
  end

  test "encodes FLOW.PUSH subscribe (0xA1), credit (0xA2), and unsubscribe (0xA3)" do
    claim = %{
      "type" => "jobs",
      "worker" => "w1",
      "lease_ms" => 15_000,
      "return" => "JOBS_COMPACT"
    }

    assert {:ok,
            <<0xA1, 42::64, 128::32, 16::32, 0x91, 4::32, "jobs", 0xFFFF_FFFF::32, 2::32, "w1",
              15_000::signed-64, 16::signed-64, -1::signed-64, 0, 25::signed-64,
              -9_223_372_036_854_775_808::signed-64, 1, 0>>} =
             FlowPushCodec.subscribe_payload(42, 128, 16, claim)

    assert {:ok, <<0xA2, 42::64, 32::32>>} = FlowPushCodec.credit_payload(42, 32)
    assert {:ok, <<0xA3, 42::64>>} = FlowPushCodec.unsubscribe_payload(42)

    assert :error = FlowPushCodec.subscribe_payload(0, 10, 4, claim)
    assert :error = FlowPushCodec.credit_payload(0, 10)
    assert :error = FlowPushCodec.unsubscribe_payload(0)
  end

  test "encodes FLAG_NO_REPLY combined with FLAG_CUSTOM_PAYLOAD" do
    {:ok, body} = FlowPushCodec.credit_payload(7, 16)

    frame =
      Protocol.encode_request(
        FlowPushCodec.credit_opcode(),
        99,
        Protocol.custom_payload(body),
        lane_id: 1,
        flags: Protocol.flag_no_reply()
      )

    assert <<"FSNP", 0x01, flags::8, 1::32, 0x025E::16, 99::64, 13::32, ^body::binary>> = frame
    assert flags == Bitwise.bor(Protocol.flag_custom_payload(), Protocol.flag_no_reply())
  end

  test "decodes 0x8A FLOW.COMPLETE_AND_CLAIM all-ok + jobs and partial/error variants" do
    job_bytes =
      <<5::32, "job-2", 2::32, "p1", 7::32, "lease-2", 9::signed-64>>

    all_ok_body =
      <<0::16, 0x8A, 0, 3::32, 0, 1::32, job_bytes::binary>>

    assert {:ok, {{:ok, "OK"}, {:ok, [["job-2", "p1", "lease-2", 9]]}}} =
             ResponseDecoder.decode(FlowPushCodec.complete_and_claim_opcode(), all_ok_body)

    partial_and_busy =
      <<0::16, 0x8A, 1, 2::32, 0, 1, 10::32, "stale-fenc", 1, 4::16, 4::32, "BUSY">>

    assert {:ok, {{:ok, ["ok", ["error", "stale-fenc"]]}, {:error, {4, "BUSY"}}}} =
             ResponseDecoder.decode(FlowPushCodec.complete_and_claim_opcode(), partial_and_busy)

    complete_err =
      <<0::16, 0x8A, 2, 1::16, 7::32, "ERR bad", 0, 0::32>>

    assert {:ok, {{:error, {1, "ERR bad"}}, {:ok, []}}} =
             ResponseDecoder.decode(FlowPushCodec.complete_and_claim_opcode(), complete_err)
  end

  test "decodes 0x8B FLOW.PUSH.BATCH jobs and termination frames" do
    job_bytes =
      <<5::32, "job-9", 0xFFFF_FFFF::32, 7::32, "lease-9", 3::signed-64>>

    jobs_payload = <<0x8B, 7::64, 0, 1::32, job_bytes::binary>>

    assert {:ok, {:jobs, 7, [["job-9", nil, "lease-9", 3]]}} =
             ResponseDecoder.decode_compact(FlowPushCodec.batch_opcode(), jobs_payload, nil)

    terminated_payload = <<0x8B, 7::64, 1, 4::16, 13::32, "server busy!!">>

    assert {:ok, {:terminated, 7, 4, "server busy!!"}} =
             ResponseDecoder.decode_compact(FlowPushCodec.batch_opcode(), terminated_payload, nil)

    assert {:error, :invalid_compact_push_batch} =
             CompactFlowPushDecoder.decode_push_batch(<<1, 2, 3>>)
  end

  test "server capabilities and server frame policy support 0x025C and 0x0260" do
    caps = %{
      "response_codecs" => %{
        "compact_response_opcodes" => %{
          "flow_complete_and_claim_v1" => [0x025C],
          "flow_push_batch_v1" => [0x0260]
        }
      }
    }

    assert {:ok, %{0x025C => "flow_complete_and_claim_v1", 0x0260 => "flow_push_batch_v1"}} =
             ServerResponseCodecs.parse(caps)

    assert {:ok, :management} = ServerFramePolicy.classify(0, FlowPushCodec.batch_opcode())

    assert {:error, {:invalid_server_frame, %{lane_id: 1, opcode: 0x0260}}} =
             ServerFramePolicy.classify(1, FlowPushCodec.batch_opcode())
  end

  test "push options validate worker and subscription parameters" do
    assert {:ok, %{"type" => "t", "worker" => "w", "limit" => 8, "block_ms" => -1}} =
             PushOptions.build_claim_payload("t", worker: "w", max_batch: 8)

    assert {:error, {:invalid_flow_option, :worker, nil}} =
             PushOptions.build_claim_payload("t", [])

    assert {:ok, 1, 64, 16} = PushOptions.subscription_params([])
    assert {:error, _reason} = PushOptions.subscription_params(max_batch: 0)
  end

  test "encodes atom partition keys :any, :auto, and :global in compact claims" do
    complete = %{
      "items" => [["job-1", "p1", "lease-1", 7]],
      "now_ms" => 1_700_000_000_000,
      "return" => "OK_ON_SUCCESS"
    }

    for {atom_key, expected} <- [any: "any", auto: "auto", global: "global"] do
      claim = %{
        "type" => "email",
        "worker" => "w1",
        "lease_ms" => 30_000,
        "limit" => 4,
        "return" => "JOBS_COMPACT",
        "partition_key" => atom_key
      }

      expected_tail = <<1, byte_size(expected)::32, expected::binary>>
      assert {:ok, part_iodata} = FlowClaimPartitionsCodec.iodata(claim)
      assert IO.iodata_to_binary(part_iodata) == expected_tail

      assert {:ok, claim_iodata} = FlowPushCodec.claim_due_iodata(claim)
      assert String.ends_with?(IO.iodata_to_binary(claim_iodata), expected_tail)

      assert {:ok, fused} = FlowPushCodec.complete_and_claim_payload(complete, claim)
      assert String.ends_with?(fused, expected_tail)

      assert {:ok, sub} = FlowPushCodec.subscribe_payload(1, 16, 4, claim)
      assert String.ends_with?(sub, expected_tail)
    end

    assert :error = FlowClaimPartitionsCodec.iodata(%{"partition_key" => :invalid})
  end
end
