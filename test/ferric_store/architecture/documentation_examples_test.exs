defmodule FerricStore.Architecture.DocumentationExamplesTest do
  # Every Elixir example of the doc comments, the guides and the README compiles
  # against this version of the package. `iex>` examples run as doctests, in
  # `test/ferric_store/doctest_test.exs`.
  use ExUnit.Case, async: true

  alias FerricStore.Test.{DocExamples, ExampleCompiler, PublicDocs}

  @root Path.expand("../../..", __DIR__)
  @moduletag timeout: 120_000

  test "examples in the doc comments compile" do
    examples =
      for {label, text} <- PublicDocs.texts(),
          {line, code} <- DocExamples.documented(text),
          not DocExamples.doctest?(code),
          do: {"#{label}, documentation line #{line}", code}

    assert length(examples) > 100
    assert_all_compile(examples)
  end

  test "examples in the guides compile" do
    examples =
      for path <- [Path.join(@root, "README.md") | Path.wildcard(Path.join(@root, "docs/*.md"))],
          {line, code} <- path |> File.read!() |> DocExamples.fenced(),
          do: {"#{Path.relative_to(path, @root)}:#{line}", code}

    assert length(examples) > 30
    assert_all_compile(examples)
  end

  test "examples stand apart from lists, which would take them in as text" do
    swallowed =
      for {label, text} <- PublicDocs.texts(),
          line <- DocExamples.inside_lists(text),
          do: "#{label}, documentation line #{line}"

    assert swallowed == [],
           "put a heading above these examples:\n  " <> Enum.join(swallowed, "\n  ")
  end

  test "a wrong example does not pass" do
    assert :ok = ExampleCompiler.check(~s|"PONG" = FerricStore.ping(client)|)
    assert :ok = ExampleCompiler.check("MyApp.Email.send(job)")

    for wrong <- [
          "FerricStore.pong(client)",
          "FerricStore.ping(client, 1, 2, 3)",
          "FerricStore.ping(clinet)",
          "%FerricStore.Error{text: \"x\"}",
          "send_email(job)",
          "Emails.send(job)",
          "FerricStore.ping(client"
        ] do
      assert {:error, [_reason | _more]} = ExampleCompiler.check(wrong), wrong
    end
  end

  test "a test module of an example does not join this suite" do
    # ExUnit takes in a module when it is compiled, while the suite still loads.
    example = """
    defmodule MyApp.SampleTest do
      use ExUnit.Case, async: true
      if Module.get_attribute(__MODULE__, :after_compile) != [], do: raise("it joined")
    end
    """

    assert ExampleCompiler.check(example) == :ok
    assert ExampleCompiler.check(String.replace(example, ", async: true", "")) == :ok
  end

  defp assert_all_compile(examples) do
    problems =
      examples
      |> Task.async_stream(fn {label, code} -> {label, code, ExampleCompiler.check(code)} end,
        timeout: 60_000
      )
      |> Enum.flat_map(fn
        {:ok, {_label, _code, :ok}} ->
          []

        {:ok, {label, code, {:error, reasons}}} ->
          ["#{label}\n#{Enum.join(reasons, "\n")}\n#{code}"]
      end)

    assert problems == [],
           "#{length(problems)} examples do not compile:\n\n" <> Enum.join(problems, "\n\n")
  end
end
