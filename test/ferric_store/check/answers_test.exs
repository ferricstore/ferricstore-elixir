defmodule FerricStore.Check.AnswersTest do
  @moduledoc "FLOW005, FLOW006 and FLOW007: what a handler returns."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  describe "FLOW005" do
    test "a target that is computed" do
      one = only(handler(~s|{:transition, "to_" <> job["payload"]}|))
      assert %{code: "FLOW005", severity: :warning, state: "charge"} = one
      assert one.message == ~s(where "charge" goes cannot be read here)
      report = check(handler("{:transition, MyApp.next(job)}"))
      assert found(report) == ["FLOW005 warning charge"]
      assert [{_file, 8, "the name of the next state"}] = report.unread
    end
  end

  describe "FLOW006" do
    test "an outcome that is not the last value" do
      one =
        only(
          handler("""
          if job["attempts"] > 3 do
            {:fail, "too often"}
          end

          :complete
          """)
        )

      assert %{code: "FLOW006", severity: :error, state: "charge", line: 9} = one
      assert one.message == ~s("charge" builds {:fail, "too often"} but does not return it)
      assert one.why =~ "only the last value of a handler counts"
    end

    test "a helper whose outcome is left out may be meant" do
      one =
        only(handler("give_up(job)\n:complete", ~s|defp give_up(_job), do: {:fail, "x"}|))

      assert %{code: "FLOW006", severity: :warning, line: 8} = one
      assert one.message == ~s|"charge" runs give_up(job\) but does not return it|
    end

    test "what is stored or handed on is no outcome" do
      for body <- [
            "outcome = {:fail, 1}\nMyApp.log(outcome)\n:complete",
            "MyApp.log({:fail, 1})\n:complete",
            ~s|_id = Workflow.step(client, "x", run: fn -> {:complete, 1} end)\n:complete|,
            "Enum.each([1], fn _one -> {:fail, 1} end)\n:complete"
          ] do
        assert found(handler(body)) == [], body
      end
    end
  end

  describe "FLOW007" do
    test "values that are no outcome" do
      for {body, message} <- [
            {":ok", "returns :ok"},
            {"nil", "returns nil"},
            {~s("done"), ~s(returns "done")},
            {"%{total: 3}", "returns %{total: 3}"},
            {"job", "returns job"},
            {"[1, 2]", "returns [1, 2]"},
            {"MyApp.Label", "returns MyApp.Label"},
            {"__MODULE__", "returns __MODULE__"},
            {"nil |> IO.inspect()", "returns nil"},
            {"with :ok <- :stop, do: :complete", "returns :stop"},
            {"case :stop do\nother -> other\nend", "returns :stop"},
            {"receive do\nafter\n1 -> :stop\nend", "returns :stop"},
            {"text = \"a\"\ntext", ~s(returns "a")},
            {"Logger.info(\"x\")", ~s|returns what Logger.info("x"\) gives, which is no outcome|},
            {"Enum.each([1], &MyApp.send/1)",
             "returns what Enum.each([1], &MyApp.send/1) gives, which is no outcome"},
            {"Shop.Repo.insert!(job)",
             "returns what Shop.Repo.insert!(job) gives, which is no outcome"},
            {~s|Flow.get(job["c"], "1")|,
             ~s|returns what Flow.get(job["c"], "1"\) gives, which is no outcome|}
          ] do
        one = only(handler(body))
        assert %{code: "FLOW007", severity: :error, state: "charge"} = one
        assert one.message == ~s("charge" #{message})
        assert one.why =~ "the worker fails the Flow for good"
        assert overview(handler(body)) == ["charge -> failed"]
      end
    end

    test "one side of && and ||" do
      assert only(handler(~s(job["a"] && :stop))).message == ~s("charge" returns :stop)
      assert only(handler(~s(job["a"] || nil))).message == ~s("charge" returns nil)
    end

    test "a function without a line returns nil" do
      for {body, rest} <- [
            {"wait(job)", "defp wait(_job) do\nend"},
            {"wait(job)", "defp wait(_job), do: (fn -> nil end).()"},
            {"case job do\nend", ""}
          ] do
        assert found(handler(body, rest)) in [["FLOW007 error charge"], []], body
      end

      assert only(handler("wait(job)", "defp wait(_job) do\nend")).message ==
               ~s("charge" returns nil)
    end

    test "the answers of a function are not those of a worker" do
      one = only(handler(~s|{:ok, job["id"]}|))
      assert %{code: "FLOW007", severity: :error} = one
      assert one.fix == ~s|return {:complete, job["id"]} when the work is done|

      one = only(handler("{:error, :no_money}"))

      assert one.fix ==
               "return {:retry, error: reason} to try again, or {:fail, :no_money} to give up"
    end

    test "options that are no list" do
      for body <- [~s({:retry, "no answer"}), ~s({:release, %{}}), ~s({:complete, 1, 2})] do
        one = only(handler(body))
        assert %{code: "FLOW007", severity: :error} = one, body
        assert one.message == ~s("charge" returns #{body}, which is no outcome)
      end
    end

    test "an if without an else" do
      one = only(handler(~s|if job["ok"], do: :complete|))
      assert %{code: "FLOW007", severity: :error} = one
      assert one.message == ~s("charge" returns nil when the condition of this if is false)
      assert one.fix == "add an else that returns an outcome"
      one = only(handler(~s|unless job["ok"], do: :complete|))
      assert one.message =~ "this unless is true"
    end

    test "a with without an else" do
      body = ~s"""
      with {:ok, label} <- MyApp.label(job["id"]) do
        {:complete, label}
      end
      """

      one = only(handler(body))
      assert %{code: "FLOW007", severity: :warning, line: 8} = one

      assert one.message ==
               ~s|"charge" returns what MyApp.label(job["id"]\) gives when that is not {:ok, label}|

      # One else is the answer to all of its steps.
      several =
        String.replace(body, " do\n", ",\n{:ok, _} <- MyApp.sent(label) do\n", global: false)

      assert %{line: 8, message: message} = only(handler(several))
      assert message == one.message

      own = "defp label(_id), do: {:error, :gone}"
      one = only(handler(String.replace(body, "MyApp.label", "label"), own))

      assert %{code: "FLOW007", severity: :error, message: ~s("charge" returns {:error, :gone})} =
               one

      fits = ~s|defp label(id), do: if(id == "1", do: {:ok, "x"}, else: {:retry, error: "x"})|
      assert found(handler(String.replace(body, "MyApp.label", "label"), fits)) == []
    end

    test "an outcome that a transaction wraps" do
      one =
        only(
          handler("""
          Shop.Repo.transaction(fn ->
            MyApp.save(job)
            :complete
          end)
          """)
        )

      assert %{code: "FLOW007", severity: :error} = one

      assert one.why =~
               "that is {:ok, value} or {:error, reason}, also when the value is an outcome"

      taken_out = """
      {:ok, outcome} = Shop.Repo.transaction(fn -> {:complete, "x"} end)
      outcome
      """

      assert found(handler(taken_out)) == []
    end

    test "a result that the codec cannot store" do
      body = ~s("charge" => fn _job -> {:complete, %{total: 3}} end)
      one = only(orders(body))
      assert %{code: "FLOW007", severity: :error} = one
      assert one.message == ~s("charge" completes with %{total: 3}, which its codec cannot store)
      assert one.fix =~ "codec: FerricStore.Codec.JSON"

      json = ~s(initial_state: "charge", codec: FerricStore.Codec.JSON)
      assert found(orders(body, "", json)) == []
      assert found(orders(body, "", ~s(initial_state: "charge", codec: MyApp.codec\(\)))) == []
      assert found(handler(~s({:complete, "three"}))) == []
    end

    test "what cannot be read is not told" do
      for body <- ["MyApp.work(job)", "apply(MyApp, :work, [job])", ~s(job["payload"])] do
        report = check(handler(body))
        assert found(report) == [], body
        assert [{_file, _line, "what this returns"}] = report.unread
      end
    end
  end
end
