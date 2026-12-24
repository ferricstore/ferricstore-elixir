defmodule FerricStore.Test.ExampleCompiler do
  @moduledoc false

  # Compiles one example of the documentation the way a reader would use it: its
  # modules as modules, its functions inside a module, and the rest as the body
  # of a function. Calls are checked by the compiler, so an example that names a
  # function, an arity or a struct field that is not there does not pass.

  # What an example may use without making it: a reader knows where these come from.
  @given ~w(client sdk url queue workflow worker job jobs subscription session node)a

  @doc "Returns `:ok` or `{:error, reasons}` for the source of one example."
  def check(code) do
    case Code.string_to_quoted(code, emit_warnings: false) do
      {:ok, ast} ->
        ast |> expressions() |> check_expressions()

      {:error, {meta, message, token}} ->
        {:error, ["line #{meta[:line]}: #{message_text(message)}#{token}"]}
    end
  end

  # A file of `config/` runs in an evaluator of its own.
  defp check_expressions([{:import, _meta, [{:__aliases__, _alias_meta, [:Config]}]} | _rest]),
    do: :ok

  defp check_expressions(expressions) do
    {modules, rest} = Enum.split_with(expressions, &match?({:defmodule, _meta, _args}, &1))
    {definitions, body} = Enum.split_with(rest, &definition?/1)

    case unbound_variables(definitions, body) do
      {:ok, names} -> compile(modules, definitions, body, names)
      {:error, _reasons} = error -> error
    end
  end

  defp unbound_variables(definitions, body) do
    names =
      for %{severity: :error, message: message} <- diagnostics([wrap(definitions, body, [])]),
          [_text, name] <- [Regex.run(~r/^undefined variable "(\w+)"/, message)],
          uniq: true,
          do: String.to_atom(name)

    case names -- @given do
      [] -> {:ok, names}
      unknown -> {:error, ["the example never says where these come from: #{inspect(unknown)}"]}
    end
  end

  defp compile(modules, definitions, body, names) do
    sources =
      Enum.map(modules, &outside_suite/1) ++
        if(definitions ++ body == [], do: [], else: [wrap(definitions, body, names)])

    case for(problem <- diagnostics(sources), not expected?(problem), do: problem.message) do
      [] -> :ok
      problems -> {:error, problems}
    end
  end

  # A test module is compiled like the others, but this suite must not run it.
  defp outside_suite(module) do
    Macro.prewalk(module, fn
      {:use, meta, [{:__aliases__, _alias_meta, [:ExUnit, :Case]} = name | options]} ->
        {:use, meta, [name, Keyword.put(List.first(options, []), :register, false)]}

      other ->
        other
    end)
  end

  defp wrap(definitions, body, names) do
    module = Module.concat(__MODULE__, "Example#{System.unique_integer([:positive])}")
    variables = Enum.map(names, &Macro.var(&1, nil))

    quote do
      defmodule unquote(module) do
        unquote_splicing(definitions)
        def __example__(unquote_splicing(variables)), do: (unquote_splicing(body ++ [:ok]))
      end
    end
  end

  defp diagnostics(sources) do
    {_result, diagnostics} =
      Code.with_diagnostics([log: false], fn ->
        try do
          for source <- sources, {module, _binary} <- Code.compile_quoted(source, "example") do
            :code.purge(module)
            :code.delete(module)
          end
        rescue
          error in CompileError -> error
          error -> send(self(), {:example_error, Exception.message(error)})
        end
      end)

    receive do
      {:example_error, message} -> [%{severity: :error, message: message} | diagnostics]
    after
      0 -> diagnostics
    end
  end

  # An example stops where its point is made, so a value that is only shown is
  # not a mistake. `MyApp` is the reader's own application.
  defp expected?(%{severity: :warning, message: message}) do
    message =~ ~r/^variable ".+" is unused/ or
      message =~ ~r/^MyApp[\w.]*\.[\w?!]+\/\d+ is undefined \(module MyApp/ or
      message =~ "clauses with the same name and arity" or
      message =~ "code block contains unused literal"
  end

  defp expected?(_error), do: false

  defp definition?({kind, _meta, _args}),
    do: kind in [:def, :defp, :@, :use, :alias, :import, :require]

  defp definition?(_expression), do: false

  defp expressions({:__block__, _meta, expressions}), do: expressions
  defp expressions(expression), do: [expression]

  defp message_text({before, rest}), do: before <> rest
  defp message_text(message), do: message
end
