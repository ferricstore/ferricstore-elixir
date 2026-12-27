defmodule Mix.Tasks.Ferricstore.CheckTest do
  @moduledoc "The command: what it prints, its options, its exit codes, and what its guide says."

  # It changes the folder, and catches what goes to standard error.
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO
  import FerricStore.Test.Checked

  alias FerricStore.Check.{Report, Results, Source}
  alias FerricStore.Test.DocExamples
  alias Mix.Tasks.Ferricstore.Check

  @moduletag :tmp_dir

  @guide Path.expand("../../../docs/check.md", __DIR__)
  @typo ~s({:transition, "shipp"})
  @wrong orders(~s("charge" => fn _job -> #{@typo} end, "ship" => fn _job -> :complete end))

  # Writes the files, and runs the command there: `{exit code, output, complaints}`.
  defp run(dir, files, arguments) do
    for {name, text} <- files do
      path = Path.join(dir, name)
      File.mkdir_p!(Path.dirname(path))
      File.write!(path, text)
    end

    File.cd!(dir, fn -> run(arguments) end)
  end

  defp run(arguments) do
    {{code, output}, complaints} = with_io(:stderr, fn -> with_io(fn -> code(arguments) end) end)
    {code, output, complaints}
  end

  defp code(arguments) do
    Check.run(arguments)
    0
  catch
    :exit, {:shutdown, code} -> code
  end

  test "the text shows the workflow and how to correct it", %{tmp_dir: dir} do
    text =
      orders(
        ~s"""
        "charge" => fn _job -> {:transition, "waiting"} end,
        "ship" => fn _job -> :complete end,
        "lost" => fn _job -> #{@typo} end
        """,
        ~s|def paid(c, id\), do: Flow.signal(c, id, signal: "p", if_state: "waiting", transition_to: "ship"\)|
      )

    assert {1, output, ""} = run(dir, [{"lib/orders.ex", text}], ["lib"])

    assert blocks(output) ==
             blocks("""
             order (lib/orders.ex:5)
               charge -> waiting
               waiting -> ship  (no handler: a signal moves it on)
               ship -> completed
               lost -> shipp  (never reached)
               shipp  (no handler: nothing here moves it on)

             lib/orders.ex:9: warning FLOW004: no Flow comes to "lost"
               why: nothing leads there from "charge"
               fix: go to it from another state, or remove it when no Flow is in it any more

             lib/orders.ex:9: error FLOW001: "lost" goes to "shipp", which has no handler
               why: no worker takes a Flow in this state, so it stays there
               fix: write "ship" if that is what you mean, or add a handler for it. If the Flow \
             waits there on purpose, for a signal or another program, add no handler, which would \
             end the wait: write # flow: external above the line

             1 workflow, 1 error, 1 warning, 0 recommendations, 0 suppressed, 0 not checked
             """)
  end

  # The order of messages about one line is not important.
  defp blocks(text),
    do: text |> String.split("\n\n") |> Enum.map(&String.trim_trailing/1) |> Enum.sort()

  test "JSON has what a program needs", %{tmp_dir: dir} do
    assert {1, output, ""} = run(dir, [{"lib/orders.ex", @wrong}], ["--json", "lib"])
    data = Jason.decode!(output)

    assert %{"errors" => 1, "workflows" => 1, "suppressed" => 0, "not_checked" => 0} = data
    assert %{"unread" => [], "diagnostics" => [first | _more], "graph" => [graph]} = data

    assert Enum.sort(Map.keys(first)) ==
             ~w(code file fix line message severity state why workflow)

    assert %{"complete" => true, "file" => "lib/orders.ex", "initial_state" => "charge"} = graph
    assert %{"line" => 5, "workflow" => "order", "states" => [state | _others]} = graph
    assert Enum.sort(Map.keys(state)) == ~w(ends line next note reached reads state)

    assert %{
             "state" => "charge",
             "next" => [%{"by" => "transition", "state" => "shipp"}],
             "ends" => [],
             "reads" => true,
             "note" => "",
             "line" => 7
           } = state
  end

  test "places that cannot be read are listed", %{tmp_dir: dir} do
    text =
      handler(~s"""
      case job["payload"] do
        nil -> {:transition, "charge"}
        _some -> Elsewhere.choose(job)
      end
      """)

    # It may end the Flow, so nobody can say that the Flow goes round for ever.
    assert {0, output, ""} = run(dir, [{"lib/orders.ex", text}], ["--json", "lib"])

    assert %{"diagnostics" => [], "not_checked" => 1, "unread" => [place]} = Jason.decode!(output)
    assert %{"file" => "lib/orders.ex", "line" => 10, "what" => "what this returns"} = place

    assert {0, output, ""} = run(dir, [], ["lib"])

    assert output =~
             "not checked, because it cannot be read before the program runs:\n  lib/orders.ex:10:"
  end

  test "states that other programs leave", %{tmp_dir: dir} do
    files = [{"lib/orders.ex", handler(~s({:transition, "waiting"}))}]
    assert {1, _output, ""} = run(dir, files, ["lib"])
    assert {0, _output, ""} = run(dir, [], ["--external", "waiting", "lib", "--external", "more"])
    assert {0, _output, ""} = run(dir, [], ["--external=waiting", "lib"])
  end

  test "arguments that say nothing", %{tmp_dir: dir} do
    assert {2, "", complaint} = run(dir, [], ["--nonsense"])
    assert complaint =~ "--nonsense: there is no such option, see mix help ferricstore.check"
    assert {2, "", complaint} = run(dir, [], ["--external"])
    assert complaint =~ "--external needs the name of a state"
  end

  test "code that cannot be read", %{tmp_dir: dir} do
    files = [
      {"bad/orders.ex", "defmodule A do\n  def a( do\nend\n"},
      {"bytes/orders.ex", <<0xFF, 0xFE>>},
      {"words/read.txt", "nothing"}
    ]

    for {path, complaint} <- [
          {"bad", "bad/orders.ex:"},
          {"bad/orders.ex", "bad/orders.ex:"},
          {"bytes", "bytes/orders.ex: this is no text"},
          {"missing", "missing: there is no such file or folder"}
        ] do
      assert {2, "", told} = run(dir, files, [path])
      assert told =~ complaint
    end

    assert {0, "no workflow found in 0 files: nothing was checked\n", ""} =
             run(dir, [], ["words"])
  end

  test "what is not your code is not read", %{tmp_dir: dir} do
    files =
      for folder <- ["_build/dev", "deps/shop", "assets/node_modules/a", ".cache"],
          do: {folder <> "/orders.ex", @wrong}

    files = [{"lib/main.ex", "defmodule Main do\nend"} | files]
    assert {0, output, ""} = run(dir, files, ["."])
    assert output =~ "no workflow found in 1 file:"
  end

  test "names are followed from file to file", %{tmp_dir: dir} do
    files = [
      {"lib/names.ex", ~s|defmodule Shop.Names do\n  def shipped, do: "shipp"\nend|},
      {"lib/orders.ex",
       orders(~s("charge" => &Shop.Steps.charge/1, "ship" => fn _job -> :complete end))},
      {"lib/steps.ex",
       "defmodule Shop.Steps do\n  def charge(_job), do: {:transition, Shop.Names.shipped()}\nend"}
    ]

    assert {1, output, ""} = run(dir, files, ["lib"])
    assert output =~ ~s(lib/steps.ex:2: error FLOW001: "charge" goes to "shipp")
    # The same file twice is one file.
    assert {1, ^output, ""} = run(dir, [], ["lib", "lib/steps.ex"])
  end

  describe "without a path" do
    test "it reads what the project is compiled from", %{tmp_dir: dir} do
      project = """
      defmodule Shop#{System.unique_integer([:positive])}.MixProject do
        use Mix.Project
        def project, do: [app: :shop, version: "1.0.0", elixirc_paths: ["lib", "web", "none"]]
      end
      """

      files = [
        {"mix.exs", project},
        {"lib/main.ex", "defmodule Main do\nend"},
        {"web/orders.ex", @wrong},
        {"test/orders_test.exs", @wrong}
      ]

      assert {1, output, ""} = in_project(dir, files)
      assert output =~ "web/orders.ex:5"
      assert output =~ "1 workflow, 1 error"
    end

    test "it reads every application of an umbrella", %{tmp_dir: dir} do
      project = """
      defmodule Shops#{System.unique_integer([:positive])}.MixProject do
        use Mix.Project
        def project, do: [apps_path: "apps", version: "1.0.0"]
      end
      """

      app = fn name ->
        """
        defmodule #{name}#{System.unique_integer([:positive])}.MixProject do
          use Mix.Project
          def project, do: [app: :#{String.downcase(name)}, version: "1.0.0"]
        end
        """
      end

      files = [
        {"mix.exs", project},
        {"apps/one/mix.exs", app.("One")},
        {"apps/one/lib/main.ex", "defmodule Main do\nend"},
        {"apps/two/mix.exs", app.("Two")},
        {"apps/two/lib/orders.ex", @wrong}
      ]

      assert {1, output, ""} = in_project(dir, files)
      assert output =~ "apps/two/lib/orders.ex:5"
    end

    defp in_project(dir, files) do
      run(dir, files, ["--nonsense"])
      # Mix keeps a project by this name.
      name = String.to_atom("shop_#{System.unique_integer([:positive])}")
      Mix.Project.in_project(name, dir, fn _module -> run([]) end)
    end
  end

  describe "the guide" do
    test "shows what the command prints", %{tmp_dir: dir} do
      files = [{"lib/my_app/orders.ex", in_guide("MyApp.Orders")}]
      assert {1, output, ""} = run(dir, files, ["lib"])
      assert File.read!(@guide) =~ "```text\n" <> output <> "```"
    end

    test "describes every rule" do
      told = Regex.scan(~r/^\| (FLOW\d+) \|/m, File.read!(@guide), capture: :all_but_first)
      assert told |> List.flatten() |> Enum.sort() == Enum.sort(Results.codes())
    end

    test "has a recipe with nothing to tell" do
      recipe = in_guide("MyApp.Packing")
      assert found(recipe) == []

      # Its check is what makes it safe.
      without = String.replace(recipe, ~s|if new?(job["id"] <> ":pack"\) do|, "if job do")
      assert without != recipe
      assert found(without) == ["FLOW103 recommendation pack"]
    end

    test "has comments that do what it says" do
      for word <- ["flow: external", "flow: ignore FLOW003"] do
        [{_line, code}] = Enum.filter(examples(), fn {_line, code} -> code =~ word end)
        text = "defmodule A do\ndef a(client) do\n#{code}\nend\nend"
        assert found(text) == []
        assert [_one] = found(String.replace(text, "# flow:", "# "))
      end
    end

    defp in_guide(module) do
      Enum.find_value(examples(), fn {_line, code} ->
        if String.starts_with?(code, "defmodule #{module} do"), do: code <> "\n"
      end)
    end

    defp examples, do: @guide |> File.read!() |> DocExamples.fenced()
  end

  test "the guides and the README have nothing to tell" do
    root = Path.expand("../../..", __DIR__)

    files =
      for path <- [Path.join(root, "README.md") | Path.wildcard(Path.join(root, "docs/*.md"))],
          Path.basename(path) != "check.md",
          {line, code} <- path |> File.read!() |> DocExamples.fenced(),
          not String.starts_with?(code, "import Config") do
        name = "#{Path.relative_to(path, root)}:#{line}"
        id = String.replace(name, ~r/\W/, "_")
        text = if code =~ ~r/^(defmodule|defp? )/m, do: code, else: "def a do\n#{code}\nend"
        {name, "defmodule Guide.#{Macro.camelize(id)} do\n#{text}\nend"}
      end

    for {name, text} <- files, {:ok, source} = Source.parse(name, text) do
      assert found(Report.of([source], [])) == [], name
    end
  end
end
