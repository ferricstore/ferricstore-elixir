defmodule FerricStore.DoctestTest do
  # Runs every `iex>` example of the documentation. These need no server.
  use ExUnit.Case, async: true

  alias FerricStore.Test.{DocExamples, PublicDocs}

  @modules for {module, texts} <- PublicDocs.texts_by_module(),
               Enum.any?(texts, &DocExamples.doctests?/1),
               do: module

  for module <- @modules, do: doctest(module)

  test "no example is left out because its module is not in the list above" do
    assert length(@modules) >= 10
  end
end
