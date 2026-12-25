defmodule FerricStore.Protocol.UntrustedErrorTest do
  use ExUnit.Case, async: true

  alias FerricStore.Protocol.CompactValueDecoder

  test "duplicate compact map-key errors do not retain server-provided keys" do
    key = String.duplicate("compact-secret", 100_000)

    encoded =
      <<2::32, compact_binary(key)::binary, compact_binary("one")::binary,
        compact_binary(key)::binary, compact_binary("two")::binary>>

    assert {:error, {:duplicate_compact_map_key, %{bytes: bytes}}} =
             result = CompactValueDecoder.take_binary_map(encoded)

    assert bytes == byte_size(key)
    refute inspect(result) =~ "compact-secret"
  end

  defp compact_binary(value), do: <<byte_size(value)::32, value::binary>>
end
