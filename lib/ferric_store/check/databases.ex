defmodule FerricStore.Check.Databases do
  @moduledoc false

  # What a call does with the tables of a database: with SQL that is in the code, or with Ecto.

  alias FerricStore.Check.{Names, Program, Queries, Services, SQL, Syntax}

  defmodule Change do
    @moduledoc false
    # `does` is `:changes` for a change by an amount, `:adds` for an INSERT without a conflict
    # clause, `:saves` for one that tells whether the row was new, `:inserts` for an insert of
    # Ecto, which a unique constraint may protect, and `:looks`.
    @type t :: %__MODULE__{}
    @enforce_keys [:does, :table]
    defstruct [:does, :table, :what, sql?: false, fixed: []]
  end

  @drivers [Postgrex, MyXQL, Tds, Exqlite]

  @doc "Puts down what each function itself does with tables, to look it up."
  @spec note(Program.t()) :: Program.t()
  def note(program) do
    changes =
      for {owner, calls} <- program.inside,
          [_one | _more] = found <- [Enum.flat_map(calls, &changes(program, &1))],
          into: %{},
          do: {owner, found}

    %{program | changes: changes}
  end

  @doc "What a call does with tables."
  @spec changes(Program.t(), Macro.t()) :: [Change.t()]
  def changes(program, node) do
    {module, name} = Syntax.callee(node) || {nil, nil}
    arguments = Syntax.arguments(node)

    cond do
      text = sql({module, name}, arguments, Services.repo?(program, module)) ->
        read(program, text)

      Services.repo?(program, module) ->
        Queries.changes(program, name, arguments)

      module == Ecto.Multi ->
        Queries.step(program, name, arguments)

      true ->
        []
    end
  end

  # SQL

  defp sql({_repo, name}, [text | _given], true) when name in [:query, :query!, :query_many],
    do: text

  defp sql({Ecto.Adapters.SQL, name}, [_repo, text | _given], _repo?)
       when name in [:query, :query!],
       do: text

  defp sql({driver, name}, [_connection, text | _given], _repo?)
       when driver in @drivers and name in [:query, :query!],
       do: text

  defp sql({driver, name}, [_connection, _name, text | _given], _repo?)
       when driver in @drivers and name in [:prepare_execute, :prepare_execute!],
       do: text

  defp sql(_callee, _arguments, _repo?), do: nil

  defp read(program, text) do
    case Names.of(program, text) do
      nil -> []
      %Names{values: texts} -> texts |> Enum.flat_map(&SQL.statements/1) |> Enum.flat_map(&said/1)
    end
  end

  defp said(%{verb: "select"} = statement), do: [change(:looks, statement)]

  defp said(statement) do
    row =
      cond do
        statement.verb != "insert" -> []
        statement.saves_a_key? -> [change(:saves, statement)]
        statement.keeps_one_row? -> []
        true -> [change(:adds, statement)]
      end

    if statement.change, do: [change(:changes, statement) | row], else: row
  end

  defp change(does, statement),
    do: %Change{does: does, table: statement.table, what: statement.change, sql?: true}
end
