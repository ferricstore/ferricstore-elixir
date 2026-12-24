defmodule FerricStore.Test.ExampleRunner do
  @moduledoc false

  # Runs the examples of a documentation text against a server, in order and with
  # the variables a reader would have. An example shows its result by matching on
  # it, so an answer that differs from the documentation raises.

  alias FerricStore.Test.{DocExamples, PublicDocs}

  @timeout 30_000

  @doc """
  The texts of a module that have examples to run, as `{label, codes}`. The label
  is the function with its arity, or the module for its own text. Doctests are left
  out, ExUnit runs them.
  """
  def examples(module) do
    texts = [
      {inspect(module), PublicDocs.moduledoc(module)}
      | for(
          {_kind, name, arity, text, _line} <- PublicDocs.items(module),
          do: {PublicDocs.label(module, name, arity), text}
        )
    ]

    for {label, text} <- texts,
        is_binary(text),
        codes = for({_line, code} <- DocExamples.documented(text), not doctest?(code), do: code),
        codes != [],
        do: {label, codes}
  end

  @doc """
  The examples of a guide to run, in order. A reader puts functions without a module
  and the lines of a configuration file somewhere else, so those are left out.
  """
  def guide(path) do
    for {_line, code} <- path |> File.read!() |> DocExamples.fenced(),
        not String.starts_with?(code, ["def ", "defp ", "@impl ", "import Config"]),
        do: code
  end

  defp doctest?(code), do: DocExamples.doctest?(code)

  @doc "Runs `setup` and then `codes`. Returns `{:ok, last_value}` or `{:error, reason}`."
  def run(codes, setup, bindings) do
    task =
      Task.Supervisor.async_nolink(supervisor(), fn ->
        {:links, before} = Process.info(self(), :links)
        {_value, bindings} = eval(setup, bindings)
        {value, _bindings} = Enum.reduce(codes, {nil, bindings}, &shown/2)
        {:links, links} = Process.info(self(), :links)
        stop_all(links -- before)
        {:ok, value}
      end)

    case Task.yield(task, @timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, {:ok, value}} -> {:ok, value}
      {:exit, reason} -> {:error, reason |> Exception.format_exit() |> String.slice(0, 1_000)}
      nil -> {:error, "did not end within #{@timeout} ms"}
    end
  end

  # Clients, sessions and nodes that an example started end with it. Stopping them
  # closes their connections; killing them would not.
  defp stop_all(started) do
    started = Enum.filter(started, &is_pid/1)
    Enum.each(started, &Process.unlink/1)

    started
    |> Task.async_stream(&stop/1, timeout: 20_000, max_concurrency: 16)
    |> Stream.run()
  end

  defp stop(pid) do
    GenServer.stop(pid, :shutdown, 15_000)
  catch
    :exit, _already_ended -> :ok
  end

  defp shown(code, {_value, bindings}) do
    case eval(code, bindings) do
      {{:error, reason}, _bindings} -> raise "the example ends with an error: #{inspect(reason)}"
      {value, bindings} -> {value, bindings}
    end
  end

  defp eval(code, bindings) do
    {{value, bindings}, _diagnostics} =
      Code.with_diagnostics([log: false], fn ->
        Code.eval_string(code, bindings, file: "an example")
      end)

    {value, bindings}
  end

  defp supervisor do
    {:ok, supervisor} = Task.Supervisor.start_link()
    supervisor
  end
end
