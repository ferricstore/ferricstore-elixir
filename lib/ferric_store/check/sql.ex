defmodule FerricStore.Check.SQL do
  @moduledoc false

  # SQL texts in the code: what each statement changes, and whether a second time changes more.
  #
  # This is no SQL parser. It finds the few forms that matter here, and says nothing about
  # the rest.

  alias FerricStore.Check.SQL.{Amount, Tokens}

  defmodule Statement do
    @moduledoc false
    # `change` is `balance = balance - 100`, when it changes a value by an amount.
    # `keeps_one_row?` when a second time adds no second row, and `saves_a_key?` when it
    # also tells whether the row was new.
    @type t :: %__MODULE__{}
    @enforce_keys [:verb, :table]
    defstruct [:verb, :table, :change, keeps_one_row?: false, saves_a_key?: false]
  end

  @verbs ["delete", "insert", "merge", "replace", "select", "update"]

  @doc "Reads the statements of a text. A text that is no SQL gives none."
  @spec statements(binary()) :: [Statement.t()]
  def statements(sql) do
    sql
    |> Tokens.read()
    |> Tokens.split(";")
    |> Enum.map(&statement(sql, &1))
    |> Enum.reject(&is_nil/1)
  end

  defp statement(sql, [first | _rest] = tokens) do
    with true <- Tokens.word?(first, ["with" | @verbs]),
         place when place != nil <- Tokens.find(tokens, @verbs) do
      {before, [verb | rest]} = Enum.split(tokens, place)
      found = read(verb.text, sql, rest)

      # `WITH new AS (INSERT ... DO NOTHING RETURNING key) UPDATE ...` checks by itself.
      if found != nil and Tokens.has?(before, ["do", "nothing"]),
        do: %Statement{verb: found.verb, table: found.table, keeps_one_row?: true},
        else: found
    else
      _no_statement -> nil
    end
  end

  defp statement(_sql, []), do: nil

  defp read(verb, sql, rest) when verb in ["insert", "replace"], do: insert(sql, verb, rest)

  defp read("update", sql, rest) do
    {table, _after} =
      rest |> Enum.drop_while(&Tokens.word?(&1, ["ignore", "only"])) |> Tokens.name()

    changes = Tokens.find(rest, ["set"])

    if table != "" and changes != nil do
      change = Amount.change(sql, Enum.drop(rest, changes + 1))
      %Statement{verb: "update", table: table, change: change}
    end
  end

  defp read("select", _sql, rest) do
    case Enum.drop_while(rest, &(not Tokens.word?(&1, ["from"]))) do
      [_from | source] ->
        {table, _after} = Tokens.name(source)
        if table != "", do: %Statement{verb: "select", table: table}

      [] ->
        nil
    end
  end

  defp read(_verb, _sql, _rest), do: nil

  defp insert(sql, verb, rest) do
    # Between them: OR IGNORE, IGNORE, LOW_PRIORITY.
    into = Tokens.find(rest, ["into"])

    if into != nil and into <= 2 do
      {how, [_into | target]} = Enum.split(rest, into)
      {table, tail} = Tokens.name(target)
      if table != "", do: inserted(sql, verb, table, how, tail)
    end
  end

  defp inserted(sql, verb, table, how, tail) do
    ignores? =
      Tokens.find(how, ["ignore"]) != nil or Tokens.has?(tail, ["do", "nothing"]) or
        Tokens.has?(tail, ["where", "not", "exists"])

    in_place? =
      Tokens.has?(tail, ["on", "conflict"], 0) or Tokens.has?(tail, ["on", "duplicate", "key"], 0)

    keeps? =
      ignores? or in_place? or verb == "replace" or Tokens.find(how, ["replace"]) != nil

    %Statement{
      verb: "insert",
      table: table,
      change: if(in_place?, do: Amount.change(sql, updates(tail))),
      keeps_one_row?: keeps?,
      saves_a_key?: ignores?
    }
  end

  # What comes after `DO UPDATE SET`, or `ON DUPLICATE KEY UPDATE`.
  defp updates(tail) do
    case Tokens.find(tail, ["update"]) do
      nil -> []
      place -> tail |> Enum.drop(place + 1) |> Enum.drop_while(&Tokens.word?(&1, ["set"]))
    end
  end
end
