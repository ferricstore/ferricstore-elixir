defmodule FerricStore.Check.Scope do
  @moduledoc false

  # What the names in the code mean at one place: aliases, imports and variables.

  alias FerricStore.Check.Syntax

  @enforce_keys [:label, :defined]
  defstruct [
    :label,
    # module => [{name, arity}], for every module in the files
    :defined,
    module: nil,
    aliases: %{},
    imports: [],
    variables: %{},
    # the function that the code is in, and what decides there whether a line is reached
    owner: nil,
    inside: []
  ]

  @type t :: %__MODULE__{}

  # Forms of the language: they look like calls, and are none.
  @forms [:!, :., :"::", :->, :<-, :%, :%{}, :{}, :<<>>, :@, :&, :^, :|, :=, :fn, :__block__] ++
           [:__aliases__, :and, :or, :not, :in, :when, :\\, :super]

  @doc "Which functions each module in a tree defines, with every arity that they can have."
  @spec definitions(Macro.t()) :: [{module(), [{atom(), arity()}]}]
  def definitions(tree), do: tree |> found(nil) |> List.flatten()

  defp found({:defmodule, _meta, [name, sections]}, outer) do
    module = inner_module(outer, name)
    body = Syntax.bare(section(sections))
    [{module, own(body)} | found(body, module)]
  end

  defp found({:__block__, _meta, lines}, outer), do: Enum.map(lines, &found(&1, outer))
  defp found(_other, _outer), do: []

  defp own({:__block__, _meta, lines}), do: Enum.flat_map(lines, &own/1)

  defp own({form, _meta, [head | _body]}) when form in [:def, :defp] do
    {name, parameters} = head(head)
    defaults = Enum.count(parameters, &match?({:\\, _meta, _parts}, &1))
    for arity <- (length(parameters) - defaults)..length(parameters), do: {name, arity}
  end

  defp own(_other), do: []

  @doc "The name and the parameters of `name(a, b) when a > b`."
  @spec head(Macro.t()) :: {atom(), [Macro.t()]}
  def head({:when, _meta, [head | _guard]}), do: head(head)
  def head({name, _meta, parameters}) when is_list(parameters), do: {name, parameters}
  def head({name, _meta, _context}) when is_atom(name), do: {name, []}
  def head(_computed), do: {:"", []}

  @doc "What is in the `do` of a list of sections."
  @spec section([{Macro.t(), Macro.t()}] | Macro.t()) :: Macro.t()
  def section(sections) do
    case Syntax.bare(sections) do
      [{name, body} | _more] -> if Syntax.bare(name) == :do, do: body
      _none -> nil
    end
  end

  # Modules

  @spec inner_module(module() | nil, Macro.t()) :: module()
  def inner_module(outer, {:__aliases__, _meta, [first | _rest] = parts}) when is_atom(first),
    do: Module.concat([outer | parts])

  def inner_module(_outer, name) do
    case Syntax.bare(name) do
      atom when is_atom(atom) -> atom
      _computed -> nil
    end
  end

  @doc "The module that an alias stands for."
  @spec module(t(), [term()]) :: module() | nil
  def module(scope, [{:__MODULE__, _meta, _context} | rest]),
    do: scope.module && Module.concat([scope.module | rest])

  def module(scope, [first | rest]) when is_atom(first),
    do: Module.concat([Map.get(scope.aliases, first, first) | rest])

  def module(_scope, _computed), do: nil

  @doc "The scope after `alias`, `require` or `import`."
  @spec with_alias(t(), atom(), Macro.t(), Macro.t()) :: t()
  def with_alias(scope, form, target, options) do
    options = Syntax.bare(options)

    case {form, targets(scope, target)} do
      {:import, [module]} ->
        %{scope | imports: [{module, only(options)} | scope.imports]}

      {_alias, modules} ->
        named = named_as(options)

        if form == :alias or named != nil,
          do: Enum.reduce(modules, scope, &put_alias(&2, named || last_part(&1), &1)),
          else: scope
    end
  end

  @spec put_alias(t(), atom(), module()) :: t()
  def put_alias(scope, name, module),
    do: %{scope | aliases: Map.put(scope.aliases, name, module)}

  defp targets(scope, {{:., _dot, [owner, :{}]}, _meta, parts}) do
    for outer <- targets(scope, owner), {:__aliases__, _meta, names} <- parts do
      Module.concat([outer | names])
    end
  end

  defp targets(scope, {:__aliases__, _meta, parts}), do: List.wrap(module(scope, parts))
  defp targets(scope, {:__MODULE__, _meta, _context}), do: List.wrap(scope.module)
  defp targets(_scope, _other), do: []

  defp named_as(options) do
    case option(options, :as) do
      {:__aliases__, _meta, [name]} -> name
      _none -> nil
    end
  end

  defp only(options) do
    case Syntax.bare(option(options, :only)) do
      names when is_list(names) -> for {name, arity} <- names, do: {name, Syntax.bare(arity)}
      _all -> nil
    end
  end

  defp option(options, name) when is_list(options),
    do: Enum.find_value(options, fn {key, value} -> if key == name, do: value end)

  defp option(_options, _name), do: nil

  @spec last_part(module()) :: atom()
  def last_part(module), do: module |> Module.split() |> List.last() |> String.to_atom()

  # Functions

  @doc "The function that a name without a module calls."
  @spec callee(t(), atom(), arity()) :: {module() | nil, atom()} | nil
  def callee(scope, name, arity) do
    cond do
      name in @forms or Macro.operator?(name, arity) -> nil
      defines?(scope, scope.module, {name, arity}) -> {scope.module, name}
      module = imported(scope, {name, arity}) -> {module, name}
      Macro.Env.lookup_import(__ENV__, {name, arity}) != [] -> {Kernel, name}
      true -> {nil, name}
    end
  end

  defp imported(scope, function) do
    Enum.find_value(scope.imports, fn {module, only} ->
      if function in (only || []) or (only == nil and defines?(scope, module, function)),
        do: module
    end)
  end

  # A module of the project, or one of the SDK itself.
  defp defines?(_scope, nil, _function), do: false

  defp defines?(scope, module, {name, arity}) do
    case scope.defined do
      %{^module => functions} ->
        {name, arity} in functions

      _not_ours ->
        String.starts_with?(inspect(module), "FerricStore.") and Code.ensure_loaded?(module) and
          function_exported?(module, name, arity)
    end
  end
end
