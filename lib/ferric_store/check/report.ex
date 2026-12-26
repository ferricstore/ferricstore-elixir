defmodule FerricStore.Check.Report do
  @moduledoc false

  # The result of a run, as text for people and AI or as JSON for programs.

  alias FerricStore.Check.{Databases, Expander, Flows, Graph, Overview, Reader}
  alias FerricStore.Check.{Results, Rules, Source, Syntax}
  alias Jason.OrderedObject

  @enforce_keys [:files, :views, :diagnostics, :suppressed, :unread]
  defstruct [:files, :views, :diagnostics, :suppressed, :unread]

  @type t :: %__MODULE__{
          files: non_neg_integer(),
          views: [Overview.t()],
          diagnostics: [struct()],
          suppressed: non_neg_integer(),
          unread: [{binary(), pos_integer(), binary()}]
        }

  @doc "Checks the workflows in these files. `external` are states that other programs leave."
  @spec of([Source.t()], [binary()]) :: t()
  def of(sources, external) do
    program = sources |> Expander.program() |> Databases.note()
    flows = Flows.find(program)
    readings = Map.new(flows.workflows, &{&1.key, Reader.workflow(program, &1)})
    results = Results.new(sources)
    graphs = Enum.map(flows.workflows, &Graph.new(flows, &1, readings, external, results))
    results = graphs |> Enum.reduce(results, &Rules.apply(&2, &1)) |> Results.check_comments()

    %__MODULE__{
      files: length(sources),
      views: graphs |> Enum.map(&Overview.of/1) |> Enum.sort_by(&{&1.file, &1.line}),
      diagnostics: Results.sorted(results),
      suppressed: Results.suppressed(results),
      unread: graphs |> Enum.flat_map(&unread/1) |> Enum.uniq() |> Enum.sort()
    }
  end

  # The places in a workflow that cannot be read.
  defp unread(graph) do
    functions = for {_state, handler} <- graph.flow.handlers, do: Syntax.at(handler.function)

    computed = for {_state, node} <- graph.own.computed, do: {node, "the name of the next state"}

    answers =
      for {_state, node} <- graph.own.unread do
        {node, if(Syntax.at(node) in functions, do: "the handler", else: "what this returns")}
      end

    for {node, what} <- graph.flow.unread ++ computed ++ answers do
      {file, line, _column} = Syntax.at(node)
      {file, line, what}
    end
  end

  @spec count(t(), Results.severity()) :: non_neg_integer()
  def count(report, severity), do: Enum.count(report.diagnostics, &(&1.severity == severity))

  # Text

  @doc "Each workflow, what is wrong, and a line of totals."
  @spec text(t()) :: binary()
  def text(report) do
    views = Enum.map(report.views, &[workflow(&1), ""])
    found = Enum.map(report.diagnostics, &[diagnostic(&1), ""])
    [views, found, unread_places(report), totals(report)] |> List.flatten() |> Enum.join("\n")
  end

  defp workflow(view) do
    states = for state <- view.states, do: "  #{state.state}#{ways(state)}#{notes(state)}"
    rest = if view.complete?, do: [], else: ["  ... and states, or handlers, that cannot be read"]
    ["#{view.workflow} (#{view.file}:#{view.line})" | states] ++ rest
  end

  defp ways(state) do
    names = state.next |> Enum.map(&elem(&1, 0)) |> Enum.uniq()
    ways = names ++ state.ends ++ if(state.reads?, do: [], else: ["?"])
    if ways == [], do: "", else: " -> " <> Enum.join(ways, " | ")
  end

  defp notes(state) do
    handler =
      cond do
        state.note != "" -> ["no handler: " <> state.note]
        state.reached? == false -> ["never reached"]
        true -> []
      end

    notes = handler ++ if(state.reads?, do: [], else: ["not all of it can be read"])
    if notes == [], do: "", else: "  (#{Enum.join(notes, "; ")})"
  end

  defp diagnostic(found) do
    [
      "#{found.file}:#{found.line}: #{found.severity} #{found.code}: #{found.message}",
      "  why: #{found.why}",
      "  fix: #{found.fix}"
    ]
  end

  defp unread_places(%{unread: []}), do: []

  defp unread_places(report) do
    places = for {file, line, what} <- report.unread, do: "  #{file}:#{line}: #{what}"
    ["not checked, because it cannot be read before the program runs:", places, ""]
  end

  defp totals(%{views: []} = report),
    do: "no workflow found in #{counted(report.files, "file")}: nothing was checked"

  defp totals(report) do
    Enum.join(
      [
        counted(length(report.views), "workflow"),
        counted(count(report, :error), "error"),
        counted(count(report, :warning), "warning"),
        counted(count(report, :recommendation), "recommendation"),
        "#{report.suppressed} suppressed",
        "#{length(report.unread)} not checked"
      ],
      ", "
    )
  end

  defp counted(1, name), do: "1 #{name}"
  defp counted(number, name), do: "#{number} #{name}s"

  # JSON

  @doc "The same as one JSON object."
  @spec json(t()) :: binary()
  def json(report) do
    Jason.encode!(
      object(
        workflows: length(report.views),
        errors: count(report, :error),
        suppressed: report.suppressed,
        not_checked: length(report.unread),
        unread:
          for({file, line, what} <- report.unread, do: object(file: file, line: line, what: what)),
        diagnostics: Enum.map(report.diagnostics, &fields/1),
        graph: Enum.map(report.views, &graph/1)
      ),
      pretty: true
    )
  end

  defp object(pairs), do: OrderedObject.new(pairs)

  defp fields(found) do
    names = [:code, :severity, :file, :line, :workflow, :state, :message, :why, :fix]
    object(for name <- names, do: {name, Map.fetch!(found, name)})
  end

  defp graph(view) do
    object(
      workflow: view.workflow,
      file: view.file,
      line: view.line,
      initial_state: view.initial_state,
      complete: view.complete?,
      states: Enum.map(view.states, &state/1)
    )
  end

  defp state(state) do
    object(
      state: state.state,
      line: state.line,
      next: for({name, by} <- state.next, do: object(state: name, by: by)),
      ends: state.ends,
      reads: state.reads?,
      reached: state.reached?,
      note: state.note
    )
  end
end
