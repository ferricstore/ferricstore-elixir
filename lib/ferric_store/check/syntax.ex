defmodule FerricStore.Check.Syntax do
  @moduledoc false

  # Questions about one node of the tree that `FerricStore.Check.Expander` made.
  #
  # The expander writes into the meta of a node:
  #
  #   * `:at` - its place, which is another one for each node.
  #   * `:head` - the line where the statement begins, or the key, that it belongs to.
  #   * `:module` - what an alias stands for.
  #   * `:calls` - the module and the name of the function that is called.
  #   * `:owner`, `:inside` - the function that a call is in, and what decides there whether
  #     it is reached.
  #   * `:binds` - what a variable stands for.
  #   * `:attribute` - the module and the name of `@name`.
  #   * `:captures` - the function that `&name/1` is.

  @type at :: {binary(), pos_integer(), non_neg_integer()}
  @long 60
  @loops [Enum, Stream, Task, Task.Supervisor]
  @once_only [:reduce_while, :start, :start_link, :async, :async_nolink, :run, :start_child]

  @doc "The place of a node, or `nil` for a bare literal."
  @spec at(Macro.t()) :: at() | nil
  def at({_form, meta, _arguments}) when is_list(meta), do: meta[:at]
  def at(_literal), do: nil

  @doc "A node that has a place. A bare literal gets the one of the node that it is in."
  @spec with_place(Macro.t(), Macro.t()) :: Macro.t()
  def with_place({_form, meta, _arguments} = node, _outer) when is_list(meta), do: node

  def with_place(literal, {_form, meta, _arguments}),
    do: {:__block__, Keyword.take(meta, [:at, :line, :column]), [literal]}

  def with_place(literal, _outer), do: literal

  @doc "The clauses of a section such as `do`, which may have none."
  @spec clauses(Macro.t()) :: [Macro.t()]
  def clauses(section) when is_list(section), do: section
  def clauses(_missing_or_empty), do: []

  @doc "What a call is for: `{module, name}`. The module is `nil` when nobody can tell."
  @spec callee(Macro.t()) :: {module() | nil, atom()} | nil
  def callee({_form, meta, arguments}) when is_list(meta) and is_list(arguments),
    do: meta[:calls]

  def callee(_node), do: nil

  @doc "Whether this function runs the one that it is given many times, as `Enum.each/2` does."
  @spec loop?({module() | nil, atom()} | nil) :: boolean()
  def loop?({module, name}), do: module in @loops and name not in @once_only
  def loop?(nil), do: false

  @spec arguments(Macro.t()) :: [Macro.t()]
  def arguments({_form, _meta, arguments}) when is_list(arguments), do: arguments
  def arguments(_node), do: []

  @doc "What an alias, `__MODULE__` or an atom such as `:httpc` stands for as a module."
  @spec module(Macro.t()) :: module() | nil
  def module({_form, meta, _arguments}) when is_list(meta), do: meta[:module]
  def module(atom) when is_atom(atom) and atom not in [nil, true, false], do: atom
  def module(_node), do: nil

  @doc "Takes the note of its line off a literal."
  @spec bare(Macro.t()) :: Macro.t()
  def bare({:__block__, _meta, [literal]}) when not is_tuple(literal), do: literal
  def bare(node), do: node

  @doc "What follows a node, as it runs: every expression that may be its value."
  @spec tails(Macro.t()) :: [Macro.t()]
  def tails({:__block__, _meta, [_one | _more] = lines}) do
    case List.last(lines) do
      last when is_tuple(last) -> tails(last)
      literal -> [literal]
    end
  end

  def tails({form, _meta, [_condition, sides]}) when form in [:if, :unless] and is_list(sides),
    do: tails(sides[:do]) ++ tails(sides[:else])

  def tails({form, _meta, arguments})
      when form in [:case, :cond, :with, :try, :receive] and is_list(arguments) do
    sections = List.last(arguments) || []

    if Keyword.keyword?(sections),
      do: for({name, part} <- sections, name != :after, tail <- of_section(part), do: tail),
      else: []
  end

  def tails(node), do: [node]

  defp of_section([{:->, _meta, _clause} | _more] = clauses),
    do: Enum.flat_map(clauses, fn {:->, _meta, [_patterns, body]} -> tails(body) end)

  defp of_section(body), do: tails(body)

  @doc "The first and the last line of a node."
  @spec lines(Macro.t()) :: {pos_integer(), pos_integer()} | nil
  def lines(node) do
    {_node, lines} = Macro.prewalk(node, [], &{&1, lines_of(&1) ++ &2})
    if lines == [], do: nil, else: Enum.min_max(lines)
  end

  defp lines_of({_form, meta, _arguments}) when is_list(meta) do
    ends = for name <- [:closing, :end], place = meta[name], do: place[:line]
    Enum.reject([meta[:line], meta[:head] | ends], &is_nil/1)
  end

  defp lines_of(_node), do: []

  @doc "The first line of a node, or of the statement that it is the value of."
  @spec head(Macro.t()) :: pos_integer()
  def head({_form, meta, _arguments}), do: min(meta[:head] || meta[:line], meta[:line])

  @doc "A node as it is written, on one line. A long one is cut."
  @spec text(Macro.t()) :: binary()
  def text(node) do
    text = node |> Macro.to_string() |> String.replace(~r/\s+/, " ")
    if String.length(text) > @long, do: String.slice(text, 0, @long) <> "...", else: text
  end

  @doc "Every node below this one, and the node itself."
  @spec all(Macro.t()) :: [Macro.t()]
  def all(node) do
    {_node, nodes} = Macro.prewalk(node, [], &{&1, [&1 | &2]})
    Enum.reverse(nodes)
  end

  @doc "Whether this is `job[key]`, or the like for any other map."
  @spec access(Macro.t()) :: {Macro.t(), Macro.t()} | nil
  def access({{:., _dot, [Access, :get]}, _meta, [owner, key]}), do: {owner, key}
  def access(_node), do: nil
end
