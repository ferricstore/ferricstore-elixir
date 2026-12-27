defmodule FerricStore.Check.Flows do
  @moduledoc false

  # Everything the files say about workflows: the workflows, and who else moves their Flows.

  alias FerricStore.Check.{Finder, Movers, Names, Program}

  defmodule Handler do
    @moduledoc false
    # `function` is the expression in the map of handlers.
    @enforce_keys [:state, :function]
    defstruct [:state, :function]
  end

  defmodule Workflow do
    @moduledoc false
    # A `FerricStore.Workflow.new/3`, or the place of a worker whose workflow is not known.
    @type t :: %__MODULE__{}
    @enforce_keys [:key, :name, :node]
    defstruct [
      :key,
      :name,
      :node,
      # `nil` when it cannot be read
      :type,
      # the states that `start/3` begins in, `nil` when they cannot be read
      :first,
      first_given?: true,
      # state => handler
      handlers: %{},
      # {node, what}: it may have more handlers then
      unread: [],
      made_here?: true,
      # whether its Flows are kept in partitions: an id is unique only in its own
      partitions?: false,
      # whether results are stored by the codec that takes no maps
      raw?: false
    ]
  end

  defmodule Signal do
    @moduledoc false
    # A `signal/3` that moves a Flow. `nil` stands for what cannot be read.
    @enforce_keys [:node, :leaves, :enters]
    defstruct [:node, :leaves, :enters]
  end

  defmodule Mention do
    @moduledoc false
    # States that other code names for Flows of a type. `nil` stands for any, or unknown.
    # `by` is `:create` or `:child` for a new Flow, with `named?` when it names its state.
    @type t :: %__MODULE__{}
    @enforce_keys [:type, :states, :node]
    defstruct [:type, :states, :node, :by, named?: true]
  end

  defmodule Start do
    @moduledoc false
    # A call that starts Flows of a type. `by` is the workflow that it goes through.
    @type t :: %__MODULE__{}
    @enforce_keys [:type, :node]
    defstruct [:type, :node, :by, names_a_state?: false, partition?: false]
  end

  defmodule Policy do
    @moduledoc false
    # Where Flows go after their last try: from one state, or from any when it is `nil`.
    @enforce_keys [:type, :target, :node]
    defstruct [:type, :state, :target, :node]
  end

  @enforce_keys [:program]
  defstruct [
    :program,
    # those with handlers
    workflows: [],
    # the others: a program makes one wherever it starts a Flow
    others: [],
    signals: [],
    # states that a loop, or a worker of a queue, takes Flows from
    claimed: [],
    # states that Flows are put in by other calls than an outcome or a signal
    entered: [],
    starts: [],
    policies: []
  ]

  @type t :: %__MODULE__{program: Program.t()}

  @doc "The state that Flows start in when nothing else is said."
  @spec first_state() :: binary()
  def first_state, do: "queued"

  @doc "Collects the workflows of a program."
  @spec find(Program.t()) :: t()
  def find(program) do
    made = Finder.workflows(program)
    {workflows, others} = made |> Enum.map(&elem(&1, 1)) |> Enum.split_with(&handles?/1)
    all = workflows ++ others
    workflows = Enum.map(workflows, &with_first(&1, all))
    Movers.collect(%__MODULE__{program: program, workflows: workflows, others: others})
  end

  # A worker need not say where Flows start: `initial_state:` counts for `start/3`, and that
  # may be called in another place, with a workflow of its own.
  defp with_first(%{first_given?: false, type: type} = workflow, all) when type != nil do
    given = for %{type: ^type, first_given?: true} = other <- all, do: other.first

    if given == [],
      do: workflow,
      else: %{workflow | first: Names.either(given), first_given?: true}
  end

  defp with_first(workflow, _all), do: workflow

  defp handles?(workflow), do: workflow.handlers != %{} or workflow.unread != []
end
