defmodule FerricStore.CodecOrderTest do
  @moduledoc """
  The same value must be the same bytes on every node: a server refuses a Flow that is made
  again with another payload. A map with atoms as keys has another order in each program,
  since it follows the order in which the program first met those atoms.
  """
  use ExUnit.Case, async: true

  alias FerricStore.Codec

  # In a map of 33 keys and more the order is that of a hash.
  defp maps do
    low = String.to_atom("order_test_z")
    high = String.to_atom("order_test_a")

    [
      %{low => 1, high => 2},
      %{"b" => 1, a: [%{low => 1, high => 2}], c: %{low => %{low => 1, high => 2}}},
      Map.new(1..100, &{"k#{&1}", &1})
    ]
  end

  test "JSON is written with its keys in order" do
    assert [first, second, third] = Enum.map(maps(), &Codec.JSON.encode/1)
    assert first == ~s({"order_test_a":2,"order_test_z":1})

    assert second ==
             ~s({"a":[#{first}],"b":1,"c":{"order_test_z":#{first}}})

    keys = for [_all, key] <- Regex.scan(~r/"(k\d+)":/, third), do: key
    assert length(keys) == 100 and keys == Enum.sort(keys)
  end

  test "JSON of other values is as before" do
    for value <- [nil, true, 1, 1.5, "x", :atom, [], [1, [2]], %{}, %{1 => "one"}] do
      assert Codec.JSON.encode(value) == Jason.encode!(value)
    end

    assert Codec.JSON.encode(%{on: ~D[2026-01-31]}) == ~s({"on":"2026-01-31"})
    assert_raise Protocol.UndefinedError, fn -> Codec.JSON.encode(%{a: {1, 2}}) end
  end

  test "JSON preserves Jason atom key semantics including nil and deterministic mixed keys" do
    assert Codec.JSON.encode(%{nil => 1}) == ~s({"nil":1})
    assert Codec.JSON.encode(%{nil => 1}) == Jason.encode!(%{nil => 1})

    assert Codec.JSON.encode(%{true => 1, false => 2, nil => 3}) ==
             ~s({"false":2,"nil":3,"true":1})

    # Mixed string and atom keys with the same JSON name sort deterministically: string before atom.
    assert Codec.JSON.encode(%{:a => 1, "a" => 2}) == ~s({"a":2,"a":1})
    assert Codec.JSON.encode(%{nil => 1, "nil" => 2}) == ~s({"nil":2,"nil":1})
  end

  test "terms are written the same way each time, and read by every version" do
    for map <- maps() do
      bytes = Codec.Term.encode(map)
      assert bytes == :erlang.term_to_binary(map, [:deterministic])
      assert Codec.Term.decode(bytes) == map
    end
  end
end
