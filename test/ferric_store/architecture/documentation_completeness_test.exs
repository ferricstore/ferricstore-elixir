defmodule FerricStore.Architecture.DocumentationCompletenessTest do
  # Every module, function, type and callback that HexDocs shows says what it is
  # for. A new public function without a doc comment fails here.
  use ExUnit.Case, async: true

  alias FerricStore.Test.{DocExamples, PublicDocs}

  test "every public module, function, type and callback is documented" do
    missing =
      for module <- PublicDocs.modules(),
          label <- missing_in(module),
          do: label

    assert missing == [], report("have no documentation", missing)
  end

  test "every public function shows what it is used for" do
    missing =
      for module <- PublicDocs.modules(),
          {kind, name, arity, text, _line} when kind in [:function, :macro] <-
            PublicDocs.items(module),
          is_binary(text),
          not generated?(name, text),
          DocExamples.documented(text) == [],
          do: PublicDocs.label(module, name, arity)

    assert missing == [], report("have no example", missing)
  end

  test "every module that is called shows an example" do
    missing =
      for module <- PublicDocs.modules(),
          Enum.any?(PublicDocs.items(module), &(elem(&1, 0) in [:function, :callback])),
          text = PublicDocs.moduledoc(module),
          is_binary(text),
          DocExamples.documented(text) == [],
          do: inspect(module)

    assert missing == [], report("have no example", missing)
  end

  test "every field of a public struct is explained" do
    missing =
      for module <- PublicDocs.modules(),
          function_exported?(module, :__struct__, 0),
          text = struct_text(module),
          field <- module.__struct__() |> Map.keys(),
          field not in [:__struct__, :__exception__],
          not String.contains?(text, "`:#{field}`"),
          do: "%#{inspect(module)}{}.#{field}"

    assert missing == [], report("are not explained", missing)
  end

  # `use GenServer` writes `child_spec/1` with this text. The module's own text shows
  # how to start it under a supervisor.
  defp generated?(:child_spec, text), do: text =~ "Returns a specification to start this module"
  defp generated?(_name, _text), do: false

  defp missing_in(module) do
    of_module = if PublicDocs.moduledoc(module) == :none, do: [inspect(module)], else: []

    of_module ++
      for {kind, name, arity, :none, line} <- PublicDocs.items(module),
          do: "#{kind} #{PublicDocs.label(module, name, arity)} (line #{line})"
  end

  # Fields are explained in the documentation of the module or of its type `t`.
  defp struct_text(module) do
    types =
      for {:type, :t, 0, text, _line} when is_binary(text) <- PublicDocs.items(module), do: text

    case PublicDocs.moduledoc(module) do
      text when is_binary(text) -> Enum.join([text | types], "\n")
      _none -> Enum.join(types, "\n")
    end
  end

  defp report(problem, labels),
    do: "#{length(labels)} public items #{problem}:\n  " <> Enum.join(labels, "\n  ")
end
