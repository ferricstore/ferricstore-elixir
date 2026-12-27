defmodule FerricStore.Check.CommentsTest do
  @moduledoc "The comments that change what the checker tells."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  @typo ~s({:transition, "shipp"})
  @told ["FLOW001 error charge"]

  test "one rule can be kept quiet at one place" do
    for body <- [
          "# flow: ignore FLOW001\n#{@typo}",
          "#{@typo} # flow: ignore FLOW001",
          "# flow: ignore FLOW003, FLOW001 it is a test\n#{@typo}",
          "# flow: ignore FLOW001\n# and another comment\n#{@typo}",
          "{\n:transition,\n# flow: ignore FLOW001\n\"shipp\"}",
          "# flow: ignore FLOW001\nif job[\"x\"], do: #{@typo}, else: :complete",
          "# flow: ignore FLOW001\nanswer = #{@typo}\nanswer"
        ] do
      report = check(handler(body))
      assert found(report) == [], body
      assert report.suppressed == 1, body
    end
  end

  test "only the rule that is named, and only there" do
    assert found(handler("# flow: ignore FLOW003\n#{@typo}")) == @told
    assert found(handler("# flow: ignore FLOW001\nx = 1\n#{@typo}")) == @told

    assert found(handler("# flow: ignore FLOW001\n\nx = 1\nif x, do: #{@typo}, else: :complete")) ==
             @told
  end

  test "a comment without a rule does nothing and says so" do
    for comment <- [
          "ignore",
          "ignore all",
          "exernal",
          "extern",
          "ignore FLOW999",
          "ignored FLOW001"
        ] do
      report = check(handler("# flow: #{comment}\n#{@typo}"))
      assert found(report) == ["FLOW000 warning ", "FLOW001 error charge"], comment
      assert hd(report.diagnostics).message =~ ~s("# flow: #{comment}" does nothing)
    end
  end

  test "other texts are no comments" do
    for body <- [
          "# flow: this is about water\n#{@typo}",
          "# ignore FLOW001\n#{@typo}",
          "# see flow: ignore FLOW001\n#{@typo}",
          "MyApp.log(\"# flow: ignore FLOW001\"); #{@typo}",
          "text = \"\"\"\n# flow: ignore FLOW999\n\"\"\"\nMyApp.log(text)\n#{@typo}"
        ] do
      assert found(handler(body)) == @told, body
    end
  end

  test "a comment at a handler is about the handler" do
    again = ~s(fn _job -> {:transition, "charge", run_at_ms: 5} end)

    assert found(orders(~s("charge" => #{again}))) == ["FLOW003 warning charge"]

    for handlers <- [
          ~s(# flow: ignore FLOW003 until it is cancelled\n"charge" => #{again}),
          ~s("charge" => # flow: ignore FLOW003\n#{again})
        ] do
      assert found(orders(handlers)) == [], handlers
    end
  end

  test "comments are read where the formatter puts them" do
    text = """
    defmodule Shop do
      def start(client) do
        # flow: ignore FLOW002 the shop starts them
        orders = FerricStore.Workflow.new(client, "order", initial_state: "new")

        FerricStore.Workflow.Worker.start_link(
          workflow: orders,
          handlers: %{
            # flow: ignore FLOW003, FLOW004 until it is cancelled
            "a" => fn _job ->
              {:transition, "a"}
            end,
            "b" => fn _job ->
              # flow: ignore FLOW103
              result =
                Shop.Repo.query!("UPDATE a SET b = b + 1")

              {:complete, result.num_rows}
            end
          }
        )
      end
    end
    """

    report = check(text)
    assert found(report) == []
    assert report.suppressed == 3
    assert report.suppressed == check(format(text)).suppressed
  end

  defp format(text), do: text |> Code.format_string!() |> IO.iodata_to_binary()

  test "a state that another program leaves" do
    waits = ~s({:transition, "waiting"})
    assert found(handler("# flow: external\n#{waits}")) == []
    assert found(check(handler(waits), ["waiting"])) == []

    assert "waiting  (no handler: external)" in overview(handler("# flow: external\n#{waits}"))
  end
end
