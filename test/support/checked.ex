defmodule FerricStore.Test.Checked do
  @moduledoc false

  # Runs the checker of workflows over a text, for its tests.

  alias FerricStore.Check.{Report, Source}

  @doc "A module with one workflow. `handlers` are the entries of its map, `rest` other functions."
  def orders(handlers, rest \\ "", options \\ ~s(initial_state: "charge")) do
    """
    defmodule Shop.Orders do
      alias FerricStore.{Flow, Workflow}

      def child_spec(client) do
        orders = Workflow.new(client, "order", #{options})
        {FerricStore.Workflow.Worker, workflow: orders, handlers: %{
          #{handlers}
        }}
      end

      #{rest}
    end
    """
  end

  @doc "The same with one handler, for the state `charge`."
  def handler(body, rest \\ ""), do: orders(~s("charge" => fn job ->\n#{body}\nend), rest)

  @doc "Checks a text, or several files: `[{name, text}]`."
  def check(files, external \\ [])
  def check(text, external) when is_binary(text), do: check([{"lib/orders.ex", text}], external)

  def check(files, external) do
    sources =
      for {name, text} <- files do
        {:ok, source} = Source.parse(name, text)
        source
      end

    Report.of(sources, external)
  end

  @doc "What was found, as `FLOW001 error charge`."
  def found(checked) when is_binary(checked), do: checked |> check() |> found()

  def found(report),
    do: for(one <- report.diagnostics, do: "#{one.code} #{one.severity} #{one.state}")

  @doc "The one thing that was found."
  def only(checked) when is_binary(checked), do: checked |> check() |> only()

  def only(report) do
    [one] = report.diagnostics
    one
  end

  @doc "The lines of the overview, without the head."
  def overview(checked) when is_binary(checked), do: checked |> check() |> overview()

  def overview(report) do
    report
    |> Report.text()
    |> String.split("\n")
    |> Enum.filter(&String.starts_with?(&1, "  "))
    |> Enum.reject(&(&1 =~ ~r/^  (why|fix): /))
    |> Enum.map(&String.trim/1)
  end
end
