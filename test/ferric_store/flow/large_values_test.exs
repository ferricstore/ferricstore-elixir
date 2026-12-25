defmodule FerricStore.Flow.LargeValuesTest do
  @moduledoc """
  A server may leave a value out that is over 64 KiB, and says so with a map in its place.
  """
  use ExUnit.Case, async: true

  alias FerricStore.{Error, Flow}
  alias FerricStore.Test.ClientRuntime

  @inline 65_536

  defmodule Store do
    use GenServer

    import Bitwise

    def start_link(owner, values),
      do: GenServer.start_link(__MODULE__, {owner, values}) |> ClientRuntime.wrap()

    @impl true
    def init(state), do: {:ok, state}

    @impl true
    def handle_call({:admitted_submission, gate, request}, from, state) do
      :ok = ClientRuntime.release_submission(gate)
      handle_call(request, from, state)
    end

    def handle_call({:command, opcode, _key, payload, context}, from, state),
      do: handle_call({:request, opcode, payload, context}, from, state)

    def handle_call({:request, _opcode, payload, _context}, _from, {owner, values} = state) do
      {refs, limit} = request(payload)
      send(owner, {:read, refs, limit})
      {:reply, {:ok, Enum.map(refs, &read(values[&1], &1, limit || 65_536))}, state}
    end

    defp request({:custom_payload, payload}) do
      <<0x9D, limit::64, _count::32, refs::binary>> = IO.iodata_to_binary(payload)
      limit = if limit < 1 <<< 63, do: limit
      {for(<<size::32, ref::binary-size(size) <- refs>>, do: ref), limit}
    end

    defp request(%{"refs" => refs} = payload),
      do: {refs, payload["value_max_bytes"] || payload["payload_max_bytes"]}

    defp read(value, ref, limit) when is_binary(value) and byte_size(value) > limit,
      do: %{"ref" => ref, "value_omitted" => true, "value_size" => byte_size(value)}

    defp read(value, _ref, _limit), do: value
  end

  setup do
    values = %{
      "small" => "s",
      "large" => String.duplicate("l", 200_000),
      "larger" => String.duplicate("m", 300_000)
    }

    {:ok, client} = Store.start_link(self(), values)
    {:ok, client: client, values: values}
  end

  test "comes whole, in its place", %{client: client, values: values} do
    assert [large, "s", nil, larger] =
             Flow.value_mget(client, ["large", "small", "gone", "larger"])

    assert {large, larger} == {values["large"], values["larger"]}

    # In one request.
    assert_received {:read, _refs, _limit}
    refute_received {:read, _refs, _limit}
  end

  test "over the limit that the caller gave is an error that says so", %{client: client} do
    for name <- [:max_bytes, :value_max_bytes, :payload_max_bytes],
        codec <- [FerricStore.Codec.Raw, FerricStore.Codec.Term] do
      assert {:error, %Error{} = error} =
               Flow.value_mget(client, ["large"], [{name, @inline}, {:codec, codec}])

      assert error.raw == {:flow_value_too_large, %{ref: "large", size: 200_000}}
      assert error.message =~ ~s("large" has 200000 bytes, more than :max_bytes)
      assert_received {:read, ["large"], @inline}
    end
  end

  test "is decoded like every other", %{client: client} do
    assert {:error, %Error{raw: {:flow_codec_decode_failed, FerricStore.Codec.JSON}}} =
             Flow.value_mget(client, ["large"], codec: FerricStore.Codec.JSON)
  end
end
