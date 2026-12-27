defmodule FerricStore.Check.WaysTest do
  @moduledoc "FLOW003 and FLOW004, and how a handler is followed from line to line."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  describe "a loop" do
    test "that never waits is an error" do
      one =
        only(
          orders(~s"""
          "charge" => fn _job -> {:transition, "check"} end,
          "check" => fn _job -> {:transition, "charge"} end
          """)
        )

      assert %{code: "FLOW003", severity: :error, state: "charge", line: 7} = one
      assert one.message == ~s("charge" goes on for ever: it only leads to "check" and back)
      assert one.fix == "return :complete or {:fail, reason} when the work is done"
    end

    test "that waits may be meant" do
      body = ~s({:transition, "charge", run_at_ms: System.system_time\(:millisecond\) + 60_000})
      one = only(handler(body))
      assert %{code: "FLOW003", severity: :warning} = one
      assert one.message == ~s("charge" goes on for ever: it only leads back to itself)
      assert one.fix =~ "# flow: ignore FLOW003"
    end

    test "with a way out" do
      for way_out <- [
            ":complete",
            ~s({:fail, "x"}),
            ~s({:retry, error: "x"}),
            "{:release, []}",
            ~s(raise "x"),
            "MyApp.decide(job)"
          ] do
        body = ~s|if job["again"], do: {:transition, "charge"}, else: #{way_out}|
        assert found(handler(body)) == [], way_out
      end
    end

    test "that only a signal ends" do
      text =
        orders(
          ~s"""
          "charge" => fn _job -> {:transition, "waiting"} end,
          "ship" => fn _job -> :complete end
          """,
          ~s"""
          def again(client, id),
            do: Flow.signal(client, id, signal: "x", if_state: "waiting", transition_to: "charge")

          def ship(client, id),
            do: Flow.signal(client, id, signal: "x", if_state: "waiting", transition_to: "ship")
          """
        )

      assert found(text) == []
    end

    test "is told once, and not for the states that lead to it" do
      text =
        orders(~s"""
        "charge" => fn _job -> {:transition, "a"} end,
        "a" => fn _job -> {:transition, "b"} end,
        "b" => fn _job -> {:transition, "a"} end
        """)

      assert found(text) == ["FLOW003 error a"]
    end
  end

  describe "a state that nothing leads to" do
    @extra ~s("charge" => fn _job -> :complete end, "ship" => fn _job -> {:transition, "mail"} end, "mail" => fn _job -> :complete end)

    test "is told once for a chain" do
      one = only(orders(@extra))
      assert %{code: "FLOW004", severity: :warning, state: "ship"} = one
      assert one.message == ~s(no Flow comes to "ship")
      assert one.why == ~s(nothing leads there from "charge")
      assert "ship -> mail  (never reached)" in overview(orders(@extra))
    end

    test "may be entered in other ways" do
      for other <- [
            ~s|def a(c), do: Flow.create(c, "1", type: "order", state: "ship")|,
            ~s|def a(c), do: Workflow.start(Workflow.new(c, "order"), "1", state: "ship")|,
            ~s|def a(w, id), do: Workflow.transition(w, id, "running", "ship", lease_token: "x")|,
            ~s|def a(c, id), do: Flow.transition(c, id, to_state: "ship")|,
            ~s|def a(c, id), do: Flow.signal(c, id, signal: "x", if_state: "old", transition_to: "ship")|,
            ~s|def a(c), do: FerricStore.SDK.Flow.schedule_create(c, %{id: "s", target: %{type: "order", state: "ship"}})|,
            ~s|def a(c), do: Flow.policy_set(c, "order", retry: [exhausted_to: "ship"])|,
            ~s|def a(c), do: Flow.policy_set(c, "order", states: %{"charge" => [retry: [exhausted_to: "ship"]]})|,
            ~s|def a(c, state), do: Flow.create(c, "1", type: "order", state: state)|,
            ~s|def a(w), do: Workflow.install_policy(w, retry: [exhausted_to: "ship"])|,
            ~s|def a(c, id), do: Flow.enqueue(c, id, type: "order", state: "ship")|,
            ~s|def a(c), do: FerricStore.SDK.Flow.create(c, %{id: "1", type: "order", state: "ship"})|,
            ~s|def a(c, items), do: FerricStore.SDK.Flow.create_many(c, %{items: items, type: "order", state: "ship"})|,
            ~s|def a(c), do: FerricStore.SDK.Flow.transition(c, %{id: "1", from_state: "a", to_state: "ship"})|,
            ~s|def a(c), do: FerricStore.SDK.Flow.policy_set(c, %{type: "order", retry: %{exhausted_to: "ship"}})|,
            ~s|def a(c), do: Flow.create(c, "1", MyApp.options())|,
            ~s|def a(c, opts), do: Flow.create(c, "1", [type: "order"] ++ opts)|,
            ~s|def a(c), do: Flow.create(c, "1", Keyword.merge([state: "ship"], type: "order"))|,
            ~s|def a(c), do: Flow.create(c, "1", Keyword.put([type: "order"], :state, "ship"))|
          ] do
        assert found(orders(@extra, other)) == [], other
      end
    end

    test "a start of another type says nothing" do
      other = ~s|def a(c), do: Flow.create(c, "1", type: "parcel", state: "ship")|
      assert found(orders(@extra, other)) == ["FLOW004 warning ship"]
    end

    test "is not told when a handler cannot be read" do
      text =
        orders(
          ~s("charge" => fn job -> MyApp.decide(job\) end, "ship" => fn _job -> :complete end)
        )

      report = check(text)
      assert found(report) == []
      assert [{_file, 7, "what this returns"}] = report.unread
      assert "charge -> ?  (not all of it can be read)" in overview(report)
    end

    test "is not told twice when an outcome is not returned" do
      text =
        orders(~s"""
        "charge" => fn _job ->
          {:transition, "ship"}
          :complete
        end,
        "ship" => fn _job -> :complete end
        """)

      assert found(text) == ["FLOW006 error charge"]
    end
  end

  test "a handler for a state of the server never runs" do
    text =
      orders(~s("charge" => fn _job -> :complete end, "failed" => fn _job -> :complete end))

    one = only(text)
    assert %{code: "FLOW004", severity: :warning, state: "failed"} = one
    assert one.message == ~s(the handler of "failed" never runs)
  end

  describe "a handler is followed" do
    test "through every form of a decision" do
      for body <- [
            ~s|if job["a"], do: {:transition, "a"}, else: {:transition, "b"}|,
            ~s|unless job["a"], do: {:transition, "a"}, else: {:transition, "b"}|,
            ~s"""
            case job["payload"] do
              "a" -> {:transition, "a"}
              _other -> {:transition, "b"}
            end
            """,
            ~s"""
            cond do
              job["a"] -> {:transition, "a"}
              true -> {:transition, "b"}
            end
            """,
            ~s"""
            with {:ok, _x} <- MyApp.get(job) do
              {:transition, "a"}
            else
              _error -> {:transition, "b"}
            end
            """,
            ~s"""
            try do
              MyApp.get(job)
              {:transition, "a"}
            rescue
              _error -> {:transition, "b"}
            end
            """,
            ~s"""
            next = if job["a"], do: "a", else: "b"
            {:transition, next}
            """,
            ~s"""
            outcome = if job["a"], do: {:transition, "a"}, else: {:transition, "b"}
            outcome
            """,
            ~s/(job["a"] \&\& {:transition, "a"}) || {:transition, "b"}/,
            ~s/IO.inspect(if(job["a"], do: {:transition, "a"}, else: {:transition, "b"}))/,
            "decide(job)",
            "job |> decide()",
            "job |> then(&decide/1)",
            "(fn one -> decide(one) end).(job)",
            "MyApp.Rules.decide(job)"
          ] do
        text =
          orders(
            """
            "charge" => fn job ->
              #{body}
            end,
            "a" => fn _job -> :complete end,
            "b" => fn _job -> :complete end
            """,
            """
            def decide(%{"payload" => "a"}), do: {:transition, "a"}
            def decide(_job), do: {:transition, "b"}

            defmodule MyApp.Rules do
              def decide(job) do
                if job["a"], do: Shop.Orders.decide(%{"payload" => "a"}), else: Shop.Orders.decide(%{})
              end
            end
            """
          )

        text = String.replace(text, "MyApp.Rules.decide", "Shop.Orders.MyApp.Rules.decide")
        assert found(text) == [], body
        assert "charge -> a | b" in overview(text), body
      end
    end

    test "through lines in the head of a with, and names that a pattern gives" do
      for body <- [
            ~s|with id = job["id"], :ok <- MyApp.check(id\), do: {:transition, "ship"}, else: (_ -> :complete\)|,
            ~s|answer = {:transition, "ship"}\nwith {:transition, _} = same <- answer, do: same|,
            ~s|case {:transition, "ship"} do\n  answer when is_tuple(answer\) -> answer\nend|,
            ~s|try do\n  MyApp.go(\)\nrescue\n  _ -> :complete\nelse\n  _ -> {:transition, "ship"}\nend|,
            ~s|for x <- job["items"], x > 1, do: MyApp.go(x\)\n{:transition, "ship"}|,
            ~s|for x <- [1], reduce: 0 do\n  sum -> sum + x\nend\n{:transition, "ship"}|
          ] do
        text =
          orders(~s("charge" => fn job ->\n#{body}\nend, "ship" => fn _job -> :complete end))

        assert found(text) == [], body

        assert "charge -> ship" in Enum.map(
                 overview(text),
                 &String.replace(&1, " | completed", "")
               ),
               body
      end
    end

    test "into the clause of a function that a call can reach" do
      text =
        orders(
          ~s("charge" => fn _job -> next(:a\) end, "a" => fn _job -> :complete end),
          ~s"""
          defp next(:a), do: {:transition, "a"}
          defp next(:b), do: {:transition, "b"}
          """
        )

      assert found(text) == []
    end

    test "with the value that a helper gives" do
      text =
        orders(
          ~s"""
          "charge" => fn job ->
            case pay(job) do
              :paid -> {:transition, "a"}
              {:error, reason} -> {:retry, error: reason}
            end
          end,
          "a" => fn job -> with(:ok <- limit(job), do: :complete) end
          """,
          ~s"""
          defp pay(job), do: if(job["x"], do: :paid, else: {:error, "no"})
          defp limit(%{"payload" => "a"}), do: {:release, []}
          defp limit(_job), do: :ok
          """
        )

      assert found(text) == []
      assert overview(text) == ["charge -> a | retry", "a -> completed | release"]
    end

    test "when functions call each other, or themselves" do
      text =
        orders(
          ~s("charge" => fn job -> one(job, 3\) end),
          ~s"""
          defp one(_job, 0), do: :complete
          defp one(job, n), do: two(job, n)
          defp two(job, n), do: one(job, n - 1)
          """
        )

      assert found(text) == []
      assert overview(text) == ["charge -> completed"]
    end

    test "quickly, when many helpers call each other" do
      helpers =
        for n <- 1..30 do
          """
          defp f#{n}(job) do
            if job["a"], do: f#{n + 1}(job), else: f#{n + 1}(job)
            f#{n + 1}(job)
          end
          """
        end

      rest = Enum.join(helpers) <> "defp f31(_job), do: :complete"

      {time, found} =
        :timer.tc(fn -> found(orders(~s|"charge" => fn job -> f1(job) end|, rest)) end)

      assert Enum.uniq(found) in [[], ["FLOW006 warning charge"]]
      assert time < 5_000_000
    end
  end

  describe "step/3 and advance/3" do
    @step ~s"""
    {job, id} =
      Workflow.step(orders, job, name: "pay", to_state: "charged", run: fn -> pay(job) end)
    """

    test "move the Flow while the handler goes on" do
      text =
        orders(
          """
          "charge" => fn job ->
            #{@step}
            Workflow.complete(orders, job["id"], lease_token: job["lease_token"], result: id)
          end,
          "charged" => fn _job -> :complete end
          """,
          "defp pay(_job), do: 1"
        )

      assert found(text) == []
      assert overview(text) == ["charge -> charged", "charged -> completed"]
    end

    test "need a handler for the state that they reach" do
      text =
        orders("""
        "charge" => fn job ->
          #{@step}
          Workflow.complete(orders, job["id"], lease_token: job["lease_token"], result: id)
        end
        """)

      one = only(text)
      assert %{code: "FLOW001", severity: :error, state: "charge"} = one

      assert one.why ==
               "if the worker dies after this line, no other worker goes on with the Flow"

      assert one.fix == "add a handler for it that does what comes after this line"
      assert "charged -> completed  (no handler: nothing here moves it on)" in overview(text)
    end

    test "leave what the handler returns without effect" do
      for {call, name} <- [
            {@step, "step"},
            {~s|job = Workflow.advance(orders, job, to_state: "charged")\nid = job["id"]\n|,
             "advance"}
          ] do
        text =
          orders("""
          "charge" => fn job ->
            #{call}
            {:complete, id}
          end,
          "charged" => fn _job -> :complete end
          """)

        one = only(text)
        assert %{code: "FLOW006", severity: :error, state: "charged"} = one, name

        assert one.message ==
                 ~s("charged" returns {:complete, id} after FerricStore.Workflow.#{name}/3, ) <>
                   "which does not count"

        assert one.fix =~ "with the job that FerricStore.Workflow.#{name}/3 gave back"
        assert one.fix =~ "FerricStore.Workflow.complete/3"
      end
    end

    test "leave the outcome in effect when they did not work" do
      text =
        orders("""
        "charge" => fn job ->
          case Workflow.step(orders, job, to_state: "charged", run: fn -> 1 end) do
            {:error, reason} -> {:retry, error: inspect(reason)}
            {job, _one} -> Workflow.transition(orders, job["id"], "running", "ship", [])
          end
        end,
        "charged" => fn _job -> {:transition, "ship"} end,
        "ship" => fn _job -> :complete end
        """)

      assert found(text) == []

      assert overview(text) == [
               "charge -> charged | retry",
               "charged -> ship",
               "ship -> completed"
             ]
    end

    test "in several lines are followed one after the other" do
      text =
        orders("""
        "charge" => fn job ->
          job = Workflow.advance(orders, job, to_state: "b")
          job = Workflow.advance(orders, job, to_state: "c")
          Workflow.fail(orders, job["id"], error: "x")
        end,
        "b" => fn _job -> {:transition, "c"} end,
        "c" => fn _job -> :complete end
        """)

      assert found(text) == []
      assert overview(text) == ["charge -> b", "b -> c", "c -> completed | failed"]
    end

    test "of the job of another workflow are something else" do
      text =
        orders("""
        "charge" => fn _job ->
          [other] = Workflow.claim(orders, "x")
          Workflow.complete(orders, other["id"], [])
          :complete
        end
        """)

      assert found(text) == []
      assert overview(text) == ["charge -> completed"]
    end
  end

  describe "a handler that finishes its Flow itself" do
    @ships ~s("ship" => fn _job -> :complete end)

    test "moves it as an outcome does" do
      for body <- [
            ~s|Workflow.transition(orders, job["id"], "running", "ship", lease_token: job["lease_token"]\)|,
            ~s|Flow.transition(client, job["id"], from_state: "running", to_state: "ship"\)|,
            ~s|id = Map.fetch!(job, "id"\)\nFlow.transition(client, id, to_state: "ship"\)|,
            ~s|%{"id" => id} = job\nFlow.transition(client, id, to_state: "ship"\)|
          ] do
        text = orders(~s("charge" => fn job ->\n#{body}\nend, #{@ships}))
        assert found(text) == [], body
        assert overview(text) == ["charge -> ship", "ship -> completed"], body
      end
    end

    test "waits for children" do
      text =
        orders("""
        "charge" => fn job ->
          Workflow.wait_for_children(orders, job, [%{id: "1", type: "page"}],
            wait_state: "printing", success: "ship", failure: "help")
        end,
        #{@ships}
        """)

      assert found(text) == ["FLOW001 error printing"]
      assert "printing -> ship | help  (no handler: waits for its children)" in overview(text)
    end

    test "with nothing after a step but an outcome" do
      for {outcome, call} <- [
            {~s({:transition, "ship"}), "transition/5"},
            {~s({:fail, "x"}), "fail/3"},
            {~s({:wait_for_children, [], wait_state: "w", success: "ship", failure: "ship"}),
             "wait_for_children/4"}
          ] do
        text =
          orders("""
          "charge" => fn job ->
            Workflow.advance(orders, job, to_state: "ship")
            #{outcome}
          end,
          #{@ships}
          """)

        assert only(text).fix =~ "with the job that FerricStore.Workflow.advance/3 gave back: "
        assert only(text).fix =~ "FerricStore.Workflow.#{call}", outcome
      end
    end
  end

  test "one condition after the other is read quickly" do
    steps = for step <- 1..40, do: "{:ok, a#{step}} <- MyApp.next(a#{step - 1})"
    matches = "a0 = job\nwith #{Enum.join(steps, ",\n")} do\n:complete\nend"

    nested =
      for step <- 1..40, reduce: ":complete" do
        inner -> "if MyApp.ready?(job, #{step}) do\n#{inner}\nelse\n:complete\nend"
      end

    cases =
      for step <- 1..40,
          do: "a#{step} = case MyApp.next(a#{step - 1}) do\n:x -> a#{step - 1}\ny -> y\nend\n"

    assert found(handler(matches)) == ["FLOW007 warning charge"]
    assert found(handler(nested)) == []
    assert found(handler("a0 = job\n#{cases}\n:complete")) == []
  end

  test "variables that are called like a part of the language" do
    for name <- ["cond", "try", "with", "for", "if", "case", "receive", "unless"] do
      text = handler("#{name} = :complete\nMyApp.log(#{name})\n#{name}")
      assert overview(text) == ["charge -> completed"], name
    end
  end

  test "aliases and the like in a function" do
    lines = "require Logger\nalias MyApp.Label\nimport MyApp.Text\nLogger.info(title(Label))"
    assert overview(handler("#{lines}\n:complete")) == ["charge -> completed"]
    assert found(handler("job\nrequire Logger")) == ["FLOW007 error charge"]
  end

  test "code that a macro fills in" do
    rest = """
    defp sent(%Order{unquote_splicing(fields)}), do: {:done, unquote_splicing(fields)}
    """

    assert found(handler("sent(job)", rest)) == ["FLOW007 error charge"]
  end

  describe "helpers that all call each other" do
    @names for number <- 1..12, do: "f#{number}"

    test "are read quickly, whatever they give each other" do
      for given <- ["job", ~s(job, "b"), "job, to", ~s(job, to <> "x"), "job, [to | []]"] do
        assert overview(tangled(given)) == ["charge -> ship", "ship -> completed"], given
      end
    end

    test "are read quickly, when they add to a list or to options" do
      for {given, start, found} <- [
            # The 1 is no option, so nobody knows what these are.
            {"[1 | if(job[\"a\"], do: to, else: [])]", "[]", []},
            {"Keyword.put(to, :a, 1)", "[]", ["FLOW101 recommendation charge"]},
            {"Map.merge(to, to)", "%{}", ["FLOW101 recommendation charge"]}
          ] do
        text =
          "job, #{given}"
          |> tangled(start)
          |> String.replace("nil ->", ~s|nil -> Req.post("https://pay.example.com", to\)\n|)

        assert Enum.uniq(found(text)) == found, given
      end
    end

    # Each helper has a clause that ends, and one that goes to each of the others.
    defp tangled(given, start \\ ~s("a")) do
      parameters = if given == "job", do: "job", else: "job, to"

      helpers =
        for name <- @names do
          others = for other <- @names, do: "#{inspect(other)} -> #{other}(#{given})\n"

          """
          defp #{name}(#{parameters}) do
            case job["next"] do
              nil -> {:transition, "ship"}
              #{others}
            end
          end
          """
        end

      call = if given == "job", do: "job", else: "job, #{start}"

      orders(
        """
        "charge" => fn job -> f1(#{call}) end,
        "ship" => fn _job -> :complete end
        """,
        Enum.join(helpers)
      )
    end
  end

  test "code that moves the Flow in a way that cannot be read is not guessed at" do
    text =
      orders("""
      "charge" => fn job ->
        Workflow.transition(orders, MyApp.id_of(job), "running", "somewhere", [])
      end,
      "ship" => fn _job -> :complete end
      """)

    assert found(text) == []
  end
end
