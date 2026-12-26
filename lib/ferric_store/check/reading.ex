defmodule FerricStore.Check.Reading do
  @moduledoc false

  # What the handlers of a workflow do: every way from a state, and every way to end.

  alias FerricStore.Check.{Names, Options, Outcome, Program, Values}

  defmodule Edge do
    @moduledoc false
    # A way from one state to another, and the code that opens it.
    @type t :: %__MODULE__{}
    @enforce_keys [:source, :target, :by, :node]
    defstruct [:source, :target, :by, :node, sure?: true, waits?: false]
  end

  defstruct edges: [],
            # state => how its handler ends the Flow, as :complete or :retry
            ends: %{},
            # states whose handler lets other code move the Flow
            by_hand: MapSet.new(),
            # {state, node}: a target, or an answer, that cannot be read
            computed: [],
            unread: [],
            # {state, node, atom}: a target that is no text
            atoms: [],
            # {state, outcome, line, sure?}: outcomes that nobody gets
            dropped: [],
            # {state, outcome, :step | :advance}: outcomes that come after such a call
            refused: [],
            # {state, outcome, kind}: answers that are no outcome, see `Answers`
            wrong: [],
            # {place, way} => call
            calls: %{}

  @type t :: %__MODULE__{}
  @type state :: binary()

  @spec edge(t(), [state()], Names.t(), map()) :: t()
  def edge(reading, sources, names, about) do
    edges =
      for source <- sources, target <- names.values do
        struct!(Edge, Map.merge(%{source: source, target: target, sure?: names.sure?}, about))
      end

    %{reading | edges: Enum.uniq(reading.edges ++ edges)}
  end

  @spec ended(t(), [state()], atom()) :: t()
  def ended(reading, states, kind) do
    ends = for state <- states, into: %{}, do: {state, MapSet.new([kind])}
    %{reading | ends: Map.merge(reading.ends, ends, fn _state, a, b -> MapSet.union(a, b) end)}
  end

  @spec by_hand(t(), [state()]) :: t()
  def by_hand(reading, states),
    do: %{reading | by_hand: MapSet.union(reading.by_hand, MapSet.new(states))}

  @doc "Adds what was seen in these states to one of the lists."
  @spec add(t(), atom(), [state()], tuple()) :: t()
  def add(reading, list, states, seen) do
    new = for state <- states, do: Tuple.insert_at(seen, 0, state)
    Map.update!(reading, list, &Enum.uniq(&1 ++ new))
  end

  @doc "Notes where an outcome takes a Flow that is in one of these states."
  @spec outcome(t(), Program.t(), [state()], Outcome.t()) :: t()
  def outcome(reading, program, states, %Outcome{kind: kind} = outcome)
      when kind in [:transition, :advance],
      do: move(reading, program, states, outcome, :transition)

  def outcome(reading, program, states, %Outcome{kind: :children} = outcome),
    do: children(reading, program, states, outcome, %{})

  def outcome(reading, _program, states, %Outcome{kind: kind}), do: ended(reading, states, kind)

  @spec move(t(), Program.t(), [state()], Outcome.t(), atom()) :: t()
  def move(reading, program, states, outcome, by) do
    waits = Options.fetch(outcome.options, :run_at_ms) != :none and by == :transition
    about = %{by: by, node: outcome.node, waits?: waits}
    target(reading, program, states, {outcome.to, outcome.targets}, about)
  end

  @doc "Notes that a parent waits, and where it goes when its children are done."
  @spec children(t(), Program.t(), [state()], Outcome.t(), Names.given()) :: t()
  def children(reading, program, states, outcome, given) do
    named = fn name ->
      node = Options.get(outcome.options, name)
      {node, node && Names.of(program, node, given)}
    end

    {_node, waiting} = wait = named.(:wait_state)
    reading = target(reading, program, states, wait, %{by: :wait, node: outcome.node})
    sources = if waiting, do: waiting.values, else: []
    after_it = if can_fail?(program, outcome), do: [:success, :failure], else: [:success]

    Enum.reduce(after_it, reading, fn name, reading ->
      about = %{by: :children, node: outcome.node}
      target(reading, program, sources, named.(name), about)
    end)
  end

  # With `on_child_failed: :ignore` it goes to `:failure` only when it waits for any of them,
  # and none was completed.
  defp can_fail?(program, outcome) do
    is = fn name -> Values.atom(program, Options.get(outcome.options, name)) end
    is.(:on_child_failed) != {:ok, :ignore} or is.(:wait) not in [{:ok, :all}, {:ok, nil}]
  end

  defp target(reading, program, states, {node, nil}, about) do
    case Values.atom(program, node) do
      {:ok, atom} when node != nil -> add(reading, :atoms, states, {about.node, atom})
      _unknown -> add(reading, :computed, states, {about.node})
    end
  end

  defp target(reading, _program, states, {_node, names}, about),
    do: edge(reading, states, names, about)
end
