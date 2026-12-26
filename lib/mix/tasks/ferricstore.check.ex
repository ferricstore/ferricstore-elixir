defmodule Mix.Tasks.Ferricstore.Check do
  @shortdoc "Finds mistakes in the code of workflows"

  @moduledoc """
  Finds mistakes in the code of workflows before you run it: a state without a handler, a
  handler that returns `:ok`, a payment that a second run would make twice.

  ```bash
  mix ferricstore.check
  mix ferricstore.check lib/shop --external waiting_for_bank
  ```

  It reads the code and never runs it. It needs no server, and does not compile the project.
  It shows each workflow with its states; compare that with what you want it to do. See
  [Check a workflow](check.md) for what it tells.

  Without a path it reads the folders that the project is compiled from, mostly `lib`, and in
  an umbrella those of every application. Give it all the code of a program: a handler or a
  signal in a file that it does not see is missing for it.

  ## Options

    * `--external STATE` - a state that a signal or another program leaves, so that it needs
      no handler. It can be given more than once.
    * `--json` - writes JSON, for programs.

  ## Comments in the code

    * `# flow: external` - the state on the next line is left by a signal or by another program.
    * `# flow: ignore FLOW003` - do not tell this about the next line.

  ## Exit code

  `0` without errors, also when there are warnings and recommendations; `1` with errors; `2`
  when a path is not there or a file is no Elixir.

  ## Examples

  Put it into the `aliases` of your `mix.exs`, so that it runs with your tests:

  ```exs
  defp aliases do
    [precommit: ["compile --warnings-as-errors", "ferricstore.check", "test"]]
  end
  ```

  In a script of your own it is a function:

      :ok = Mix.Tasks.Ferricstore.Check.run(["lib"])
  """

  use Mix.Task

  alias FerricStore.Check.{Files, Report}

  @switches [external: :keep, json: :boolean]

  @doc """
  Runs the check with the arguments of the command line.

  It returns `:ok` when there are no errors, and otherwise ends with the exit code.

  ## Examples

      Mix.Tasks.Ferricstore.Check.run(["lib", "--external", "waiting_for_bank"])
  """
  @impl Mix.Task
  @spec run([binary()]) :: :ok
  def run(arguments) do
    case OptionParser.parse(arguments, strict: @switches) do
      {options, paths, []} -> check(paths, options)
      {_options, _paths, [wrong | _more]} -> stop(complaint(wrong))
    end
  end

  defp check(paths, options) do
    case Files.read(if(paths == [], do: of_the_project(), else: paths)) do
      {:ok, sources} ->
        report = Report.of(sources, Keyword.get_values(options, :external))
        # The shell of Mix would write the name of the project above it, which is no JSON.
        IO.puts(if options[:json], do: Report.json(report), else: Report.text(report))
        if Report.count(report, :error) > 0, do: exit({:shutdown, 1}), else: :ok

      {:error, message} ->
        stop(message)
    end
  end

  defp complaint({"--external", nil}), do: "--external needs the name of a state"

  defp complaint({name, _value}),
    do: "#{name}: there is no such option, see mix help ferricstore.check"

  defp stop(message) do
    Mix.shell().error(message)
    exit({:shutdown, 2})
  end

  # Folders that are not there are left out: `elixirc_paths` may name some.
  defp of_the_project do
    folders =
      case Mix.Project.apps_paths() do
        nil -> Mix.Project.config()[:elixirc_paths] || ["lib"]
        apps -> for {_app, path} <- Enum.sort(apps), do: Path.join(path, "lib")
      end

    case Enum.filter(folders, &File.exists?/1) do
      [] -> ["."]
      folders -> folders
    end
  end
end
