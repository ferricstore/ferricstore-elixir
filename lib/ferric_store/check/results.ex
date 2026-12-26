defmodule FerricStore.Check.Results do
  @moduledoc false

  # Collects what the rules find, except for what a comment tells to ignore.

  alias FerricStore.Check.{Source, Syntax}

  defmodule Diagnostic do
    @moduledoc false
    # One thing that is wrong or doubtful, with the reason and the way to correct it.
    @type t :: %__MODULE__{}
    @enforce_keys [:code, :severity, :file, :line, :workflow, :state, :message, :why, :fix]
    defstruct [:code, :severity, :file, :line, :workflow, :state, :message, :why, :fix]
  end

  @codes for(number <- 0..7, do: "FLOW00#{number}") ++ ["FLOW101", "FLOW102", "FLOW103"]
  @ignore ~r/^ignore\s+(FLOW\d{3}(?:\s*,\s*FLOW\d{3})*)\b/
  @external ~r/^external\b/

  @enforce_keys [:sources]
  defstruct [:sources, found: %{}, ignored: MapSet.new()]

  @type severity :: :error | :warning | :recommendation
  @type t :: %__MODULE__{}
  @typedoc "The message, the reason and the way to correct it."
  @type said :: {binary(), binary(), binary()}

  @doc "Every rule, which is what a comment can name."
  @spec codes() :: [binary()]
  def codes, do: @codes

  @spec new([Source.t()]) :: t()
  def new(sources), do: %__MODULE__{sources: Map.new(sources, &{&1.label, &1})}

  @doc "Adds what was found at a node, unless a comment there says to ignore it."
  @spec add(t(), binary(), severity(), Macro.t(), {binary(), binary() | nil}, said()) :: t()
  def add(results, code, severity, node, {workflow, state}, {message, why, fix}) do
    {label, line, _column} = Syntax.at(node)

    found = %Diagnostic{
      code: code,
      severity: severity,
      file: label,
      line: line,
      workflow: workflow,
      state: state,
      message: message,
      why: why,
      fix: fix
    }

    key = {label, line, code, state, message}

    if Enum.any?(comments(results, node), &(code in ignored(&1))),
      do: %{results | ignored: MapSet.put(results.ignored, key)},
      else: %{results | found: Map.put_new(results.found, key, found)}
  end

  @doc "The comments about a node. For a function: those before its first line of code."
  @spec comments(t(), Macro.t()) :: [binary()]
  def comments(results, node) do
    {label, _line, _column} = Syntax.at(node)
    Source.comments_at(results.sources[label], lines(node))
  end

  defp lines({:fn, _meta, [{:->, _arrow, [_parameters, body]} | _more]} = node) do
    {first, last} = Syntax.lines(node)

    case Syntax.lines(body) do
      {begins, _ends} -> {first, max(begins - 1, first)}
      nil -> {first, last}
    end
  end

  defp lines(node), do: Syntax.lines(node)

  @doc "Whether a comment says that other code moves the Flow on."
  @spec external?(t(), Macro.t()) :: boolean()
  def external?(results, node), do: Enum.any?(comments(results, node), &(&1 =~ @external))

  defp ignored(comment) do
    case Regex.run(@ignore, comment) do
      [_all, codes] -> String.split(codes, ~r/\s*,\s*/)
      nil -> []
    end
  end

  @doc "Tells about a comment that was meant for the checker and says nothing to it."
  @spec check_comments(t()) :: t()
  def check_comments(results) do
    for {label, source} <- results.sources,
        {line, comment} <- source.comments,
        useless?(comment),
        reduce: results do
      results ->
        node = {:comment, [at: {label, line, 0}, line: line], nil}

        add(results, "FLOW000", :warning, node, {"", nil}, {
          ~s("# flow: #{comment}" does nothing),
          "a comment has to name the rules it is about, so that it hides no others",
          "write # flow: ignore FLOW001, or # flow: external for a state that other code handles"
        })
    end
  end

  defp useless?(comment) do
    codes = ignored(comment)
    word = comment |> String.split(~r/\W/) |> List.first()
    said? = comment =~ @external or (codes != [] and codes -- @codes == [])
    not said? and Enum.any?(["ignore", "external"], &(String.jaro_distance(word, &1) > 0.8))
  end

  @doc "Everything that was found, in the order of the code."
  @spec sorted(t()) :: [Diagnostic.t()]
  def sorted(results),
    do: results.found |> Enum.sort_by(&elem(&1, 0)) |> Enum.map(&elem(&1, 1))

  @spec suppressed(t()) :: non_neg_integer()
  def suppressed(results), do: MapSet.size(results.ignored)
end
