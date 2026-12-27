defmodule FerricStore.Check.TargetsTest do
  @moduledoc "FLOW001 and FLOW002: every state that a Flow goes to, or starts in, is handled."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  alias FerricStore.Check.Report

  @done ~s("charge" => fn _job -> :complete end)

  test "a target without a handler is an error" do
    one =
      only(
        orders(~s"""
        "charge" => fn _job -> {:transition, "shipp"} end,
        "ship" => fn _job -> :complete end
        """)
      )

    assert %{code: "FLOW001", severity: :error, state: "charge", line: 7} = one
    assert one.message == ~s("charge" goes to "shipp", which has no handler)
    assert one.why == "no worker takes a Flow in this state, so it stays there"
    assert one.fix =~ ~s(write "ship" if that is what you mean, or add a handler for it)
    assert one.fix =~ "# flow: external"
  end

  test "a workflow that fits together is silent" do
    text =
      orders(~s"""
      "charge" => fn job ->
        case MyApp.Payments.charge(job["id"]) do
          {:ok, id} -> {:transition, "ship", values: %{"charge" => id}}
          {:error, reason} -> {:retry, error: inspect(reason)}
        end
      end,
      "ship" => fn _job -> {:complete, "shipped"} end
      """)

    assert found(text) == []
    assert overview(text) == ["charge -> ship | retry", "ship -> completed"]
  end

  test "several lines that go to one missing state are told once" do
    one =
      only(
        handler(~s"""
        if job["payload"] == "a" do
          {:transition, "hold"}
        else
          {:transition, "hold", values: %{"why" => "b"}}
        end
        """)
      )

    assert one.message =~ ~s("hold", which has no handler \(also on line 11\))
  end

  describe "signals" do
    test "a state that a signal leaves needs no handler" do
      text =
        orders(
          ~s"""
          "charge" => fn _job -> {:transition, "waiting"} end,
          "ship" => fn _job -> :complete end
          """,
          ~s"""
          def paid(client, id) do
            Flow.signal(client, id, signal: "paid", if_state: ["waiting"], transition_to: "ship")
          end
          """
        )

      assert found(text) == []

      assert overview(text) == [
               "charge -> waiting",
               "waiting -> ship  (no handler: a signal moves it on)",
               "ship -> completed"
             ]
    end

    test "a signal that only leaves a note does not help" do
      signal = ~s{def note(client, id), do: Flow.signal(client, id, signal: "seen")}
      text = orders(~s("charge" => fn _job -> {:transition, "waiting"} end), signal)
      assert found(text) == ["FLOW001 error charge"]
    end

    test "a signal that cannot be read makes it a warning" do
      signal = ~s"""
      def move(client, id, from),
        do: Flow.signal(client, id, signal: "go", if_state: from, transition_to: "charge")
      """

      one = only(orders(~s("charge" => fn _job -> {:transition, "waiting"} end), signal))
      assert %{code: "FLOW001", severity: :warning} = one
      assert one.why =~ "not all of the code can be read, so this may be right"
    end

    test "a signal to a state that nothing handles" do
      signal = ~s"""
      def go(client, id),
        do: Flow.signal(client, id, signal: "x", if_state: "waiting", transition_to: "shipp")
      """

      text = orders(~s("charge" => fn _job -> {:transition, "waiting"} end), signal)
      assert found(text) == ["FLOW001 warning waiting"]
    end

    test "a signal to a state of the server is an error" do
      signal = ~s"""
      def go(client, id),
        do: Flow.signal(client, id, signal: "x", if_state: "waiting", transition_to: "completed")
      """

      text = orders(~s("charge" => fn _job -> {:transition, "waiting"} end), signal)
      assert %{severity: :error, message: message} = only(text)
      assert message == ~s("waiting" goes to "completed", which the server refuses)
    end
  end

  test "states that other programs leave are named in the command or in the code" do
    text = orders(~s("charge" => fn _job -> {:transition, "waiting"} end))
    assert found(check(text)) == ["FLOW001 error charge"]
    assert found(check(text, ["waiting"])) == []

    assert found(
             handler("""
             # flow: external
             {:transition, "waiting"}
             """)
           ) == []

    assert found(handler(~s({:transition, "waiting"} # flow: external the bank))) == []
  end

  describe "loops of your own" do
    test "a state that one claims has a handler" do
      handlers = ~s("charge" => fn _job -> {:transition, "robot"} end)

      for claim <- [
            ~s|def loop(client), do: Flow.claim_due(client, "order", worker: "w", state: "robot")|,
            ~s|def loop(client), do: Flow.claim_due(client, "order", states: ["a", "robot"])|,
            ~s|def loop(w), do: Workflow.claim(w, "robot", limit: 5)|,
            ~s|def loop(client), do: Workflow.claim(Workflow.new(client, "order"), "robot")|,
            ~s|def loop(w, jobs), do: Workflow.complete_and_claim(w, jobs, "robot", limit: 5)|,
            ~s|def loop(c), do: FerricStore.SDK.Flow.claim_due(c, %{type: "order", state: "robot"})|,
            ~s|def loop(c, jobs), do: Flow.complete_and_claim(c, jobs, "order", state: "robot")|,
            ~s|def loop(client), do: FerricStore.Queue.new(client, "order", state: "robot")|
          ] do
        assert found(orders(handlers, claim)) == [], claim
      end
    end

    test "one that takes any state makes it a warning, and one of another type nothing" do
      handlers = ~s("charge" => fn _job -> {:transition, "robot"} end)
      any = ~s|def loop(client), do: Flow.claim_due(client, "order", worker: "w")|
      other = ~s|def loop(client), do: Flow.claim_due(client, "parcel", state: "robot")|
      assert found(orders(handlers, any)) == ["FLOW001 warning charge"]
      assert found(orders(handlers, other)) == ["FLOW001 error charge"]
    end
  end

  test "the server refuses a move to one of its own states" do
    for {state, fix} <- [
          {"completed", "return {:complete, result}"},
          {"failed", "return {:fail, reason}"},
          {"running", "write a state of your own"}
        ] do
      one = only(handler(~s({:transition, "#{state}"})))
      assert %{code: "FLOW001", severity: :error} = one
      assert one.message == ~s("charge" goes to "#{state}", which the server refuses)
      assert one.fix =~ fix
    end
  end

  test "the name of a state is text and no atom" do
    one = only(handler("{:transition, :packed}"))
    assert %{code: "FLOW001", severity: :error, fix: ~s(write "packed")} = one
    assert one.message == ~s("charge" goes to :packed, which is an atom)
    assert overview(handler("{:transition, :packed}")) == ["charge -> :packed"]
  end

  describe "names of states" do
    test "may be attributes, variables, tables and functions" do
      rest = ~S"""
      @next "ship"
      @table %{"a" => "ship", "b" => "ship"}
      defp next, do: "ship"
      defp next(true), do: "ship"
      defp next(false), do: @next
      """

      for body <- [
            "{:transition, @next}",
            "state = @next\n{:transition, state}",
            "{:transition, next()}",
            ~s|{:transition, next(job["paid"])}|,
            ~s|{:transition, @table[job["payload"]]}|,
            ~s|{:transition, Map.fetch!(@table, job["payload"])}|,
            ~s|{:transition, if(job["paid"], do: "ship", else: @next)}|,
            ~S"""
            :ship |> to_string() |> then(&{:transition, &1})
            """
          ] do
        text =
          orders(
            ~s("charge" => fn job ->\n#{body}\nend, "ship" => fn _job -> :complete end),
            rest
          )

        assert found(text) == [], body
        assert "charge -> ship" in overview(text), body
      end
    end

    test "may be the keys of the handlers" do
      text =
        orders(
          ~s(@first => &charge/1, "ship" => &__MODULE__.ship/1),
          ~s"""
          @first "charge"
          def charge(_job), do: {:transition, "ship"}
          def ship(_job), do: :complete
          """
        )

      assert found(text) == []
      assert overview(text) == ["charge -> ship", "ship -> completed"]
    end
  end

  describe "children" do
    @children ~s"""
    "charge" => fn job ->
      pages = for n <- 1..3, do: %{id: job["id"] <> ":" <> n, type: "page"}
      {:wait_for_children, pages, wait_state: "printing", success: "bind", failure: "failed"}
    end,
    "bind" => fn _job -> :complete end
    """

    test "a parent waits in a state without a handler, and may end in one of the server's" do
      assert found(orders(@children)) == []

      assert overview(orders(@children)) == [
               "charge -> printing",
               "printing -> bind | failed  (no handler: waits for its children)",
               "bind -> completed"
             ]
    end

    test "the state after them needs a handler" do
      text = orders(String.replace(@children, ~s("bind" => fn), ~s("bnd" => fn)))
      assert "FLOW001 error printing" in found(text)
    end

    test "the state after a failed child counts only when a Flow can come there" do
      options = ~s|wait_state: "w", success: "done", failure: "help"|
      wait = &handler_and_done(~s|{:wait_for_children, [%{id: "1", type: "x"}], #{&1}}|)
      assert found(wait.(options)) == ["FLOW001 error w"]
      assert found(wait.(options <> ", on_child_failed: :ignore")) == []
      assert found(wait.(options <> ", on_child_failed: :ignore, wait: :all")) == []

      assert found(wait.(options <> ", on_child_failed: :ignore, wait: :any")) == [
               "FLOW001 error w"
             ]
    end

    defp handler_and_done(body) do
      orders(~s("charge" => fn _job -> #{body} end, "done" => fn _job -> :complete end))
    end

    test "a child does not know the first state of its workflow" do
      page = fn child ->
        ~S"""
        defmodule Shop.Pages do
          def child_spec(client) do
            pages = FerricStore.Workflow.new(client, "page", initial_state: "print")
            {FerricStore.Workflow.Worker, workflow: pages, handlers: %{"print" => fn _job -> :complete end}}
          end

          def split(books, job) do
            FerricStore.Workflow.wait_for_children(books, job, CHILDREN,
              wait_state: "w", success: "s", failure: "f")
          end

          defp child(n), do: %{id: "p#{n}", type: "page", state: "print"}
          defp lost(n), do: %{id: "p#{n}", type: "page"}
        end
        """
        |> String.replace("CHILDREN", child)
      end

      one = only(page.(~s([%{id: "1", type: "page"}])))
      assert %{code: "FLOW002", severity: :error, workflow: "page", state: "queued"} = one
      assert one.message == ~s(this child of type "page" starts in "queued", which has no handler)
      assert one.fix =~ ~s(name the state: state: "print")

      for child <- [
            ~S|[%{id: "1", type: "page", state: "print"}]|,
            ~S|[[id: "1", type: "page", state: "print"]]|,
            ~S|Enum.map(1..3, fn n -> %{id: "p#{n}", type: "page", state: "print"} end)|,
            ~S|[%{id: "1", type: "page", state: "print"}] ++ [%{id: "2", type: "other"}]|,
            ~S|Enum.map(1..3, &child/1)|,
            ~S|Enum.map(1..3, &MyApp.child/1)|,
            ~S|Enum.map(1..3, MyApp.child())|,
            ~S|Enum.map(job["pages"], fn n when n > 1 -> child(n); n -> child(n) end)|,
            ~S|MyApp.children(job)|,
            ~S|[%{id: "1", type: "other"}]|
          ] do
        assert found(page.(child)) == [], child
      end

      for child <- [
            ~S|Enum.map(1..3, fn n -> %{id: "p#{n}", type: "page"} end)|,
            ~S|for(n <- 1..3, do: %{id: "p#{n}", type: "page"})|,
            ~S|[%{id: "1", type: "page", state: "print"}] ++ [%{id: "2", type: "page"}]|,
            ~S|Enum.map(1..3, &lost/1)|,
            ~S|[%{id: "1", type: "page", state: "prnt"}]|
          ] do
        assert ["FLOW002 error " <> _state] = found(page.(child)), child
      end
    end
  end

  describe "the first state" do
    test "needs a handler" do
      one = only(orders(~s("ship" => fn _job -> :complete end), "", ~s(initial_state: "shp")))
      assert %{code: "FLOW002", severity: :error, state: "shp", line: 5} = one
      assert one.message == ~s(Flows start in "shp", which has no handler)
      assert one.fix =~ ~s(write "ship" if that is what you mean)
    end

    test "is queued when nothing is said" do
      one = only(orders(@done, "", "lease_ms: 5"))
      assert %{code: "FLOW002", severity: :error, state: "queued"} = one
      assert one.message =~ ~s(no initial_state: is given, so Flows start in "queued")
      assert one.fix == ~s(give the first state, such as initial_state: "charge")
      assert found(orders(~s("queued" => fn _job -> :complete end), "", "lease_ms: 5")) == []
    end

    test "that cannot be read is not guessed at" do
      done = ~s("charge" => fn _job -> :complete end)

      for options <- [
            "initial_state: MyApp.first()",
            "MyApp.options()",
            "[codec: FerricStore.Codec.JSON] ++ MyApp.options()"
          ] do
        assert found(orders(done, "", options)) == [], options
      end
    end

    test "may wait for a signal, or for another program" do
      text = orders(@done, "", ~s(initial_state: "new"))
      assert found(check(text, ["new"])) == []
      assert found(String.replace(text, "orders = W", "# flow: external\norders = W")) == []

      signal = ~s"""
      def go(client, id),
        do: Flow.signal(client, id, signal: "go", if_state: "new", transition_to: "charge")
      """

      assert found(orders(@done, signal, ~s(initial_state: "new"))) == []
    end

    test "does not matter when each start names its state" do
      start = ~s|def start(w), do: Workflow.start(w, "1", state: "charge")|
      text = orders(@done, start, "lease_ms: 5")
      # `w` may be any workflow, so nobody knows.
      assert found(text) == ["FLOW002 error queued"]

      known = ~s|def start(c), do: Flow.create(c, "1", type: "order", state: "charge")|
      assert found(orders(@done, known, "lease_ms: 5")) == []
    end

    test "is the one of the workflow that starts the Flow" do
      web = fn options ->
        ~s"""
        defmodule ShopWeb.OrderController do
          def create(client, id) do
            orders = FerricStore.Workflow.new(client, "order"#{options})
            FerricStore.Workflow.start(orders, id)
          end
        end
        """
      end

      run = &check([{"lib/orders.ex", orders(@done)}, {"lib/web.ex", web.(&1)}])
      assert found(run.(~s(, initial_state: "charge"))) == []

      assert %{file: "lib/web.ex", line: 3, code: "FLOW002", severity: :error} = only(run.(""))
      assert %{state: "chrge"} = only(run.(~s(, initial_state: "chrge")))
    end

    test "is taken from the place that starts, when the worker does not say it" do
      web = ~s"""
      defmodule ShopWeb.OrderController do
        def create(client, id) do
          orders = FerricStore.Workflow.new(client, "order", initial_state: "charge")
          FerricStore.Workflow.start(orders, id)
        end
      end
      """

      report = check([{"lib/orders.ex", orders(@done, "", "lease_ms: 5")}, {"lib/web.ex", web}])
      assert found(report) == []
      assert [%{initial_state: "charge"}] = report.views
    end

    test "is not known to a call that makes a Flow by its type" do
      create = fn options ->
        orders(@done, ~s|def new(c), do: Flow.create(c, "1", type: "order"#{options})|)
      end

      one = only(create.(""))
      assert %{code: "FLOW002", severity: :error, state: "queued"} = one

      assert one.message ==
               ~s(this starts a Flow of type "order" in "queued", which has no handler)

      assert one.fix =~ ~s(state: "charge")
      assert one.fix =~ "FerricStore.Workflow.start/3"
      assert found(create.(~s(, state: "charge"))) == []

      many = ~s|def new(c), do: Flow.create_many(c, ["1", "2"], type: "order")|
      assert found(orders(@done, many)) == ["FLOW002 error queued"]
    end
  end

  describe "handlers" do
    test "of several workers belong to one workflow" do
      text = ~s"""
      defmodule Shop do
        alias FerricStore.Workflow.Worker

        def orders(client), do: FerricStore.Workflow.new(client, "order", initial_state: "charge")

        def children(client) do
          [
            {Worker, workflow: orders(client), handlers: %{"charge" => fn _job -> {:transition, "ship"} end}},
            Supervisor.child_spec({Worker, workflow: orders(client), handlers: %{"ship" => fn _job -> :complete end}}, id: :ship)
          ]
        end
      end
      """

      assert found(text) == []
      assert overview(text) == ["charge -> ship", "ship -> completed"]
    end

    test "of two programs with the same type belong together" do
      warehouse = ~s"""
      defmodule Warehouse do
        def start(client) do
          FerricStore.Workflow.Worker.start_link(
            workflow: FerricStore.Workflow.new(client, "order"),
            handlers: %{"ship" => fn _job -> :complete end}
          )
        end
      end
      """

      report =
        check([
          {"a.ex", orders(~s("charge" => fn _job -> {:transition, "ship"} end))},
          {"b.ex", warehouse}
        ])

      assert found(report) == []
      assert length(report.views) == 2
    end

    test "may be put together from maps" do
      text = ~S"""
      defmodule Shop do
        def start(client) do
          orders = FerricStore.Workflow.new(client, "order", initial_state: "charge")
          FerricStore.Workflow.Worker.start_link(workflow: orders, handlers: handlers())
        end

        defp handlers do
          %{"charge" => fn _job -> {:transition, "ship"} end}
          |> Map.merge(Map.new([{"ship", fn _job -> {:transition, "late"} end}]))
          |> Map.put("late", &late/1)
        end

        defp late(_job), do: :complete
      end
      """

      assert found(text) == []
      assert overview(text) == ["charge -> ship", "ship -> late", "late -> completed"]
    end

    test "with names that cannot be read make it a warning" do
      text =
        orders(
          ~s|"charge" => fn _job -> {:transition, "ship"} end, name() => fn _job -> :complete end|
        )

      report = check(text)
      assert found(report) == ["FLOW001 warning charge"]
      assert [{"lib/orders.ex", _line, "the names of the states"}] = report.unread
      assert "... and states, or handlers, that cannot be read" in overview(report)
    end

    test "of a workflow from elsewhere are checked as far as they go" do
      text = ~s"""
      defmodule Shop do
        def start(orders) do
          FerricStore.Workflow.Worker.start_link(
            workflow: orders,
            handlers: %{"charge" => fn _job -> {:transition, "ship"} end}
          )
        end
      end
      """

      report = check(text)
      assert found(report) == ["FLOW001 warning charge"]
      assert [%{workflow: "orders", complete?: false}] = report.views
      assert [{_file, 4, "which workflow this is"}] = report.unread
    end

    test "are found through a parameter" do
      text = ~s"""
      defmodule Shop do
        def run(client) do
          start(FerricStore.Workflow.new(client, "order", initial_state: "charge"), %{
            "charge" => fn _job -> {:transition, "shipp"} end
          })
        end

        defp start(workflow, handlers),
          do: FerricStore.Workflow.Worker.start_link(workflow: workflow, handlers: handlers)
      end
      """

      assert %{severity: :error, workflow: "order"} = only(text)
    end
  end

  test "a wait with a time limit needs a handler" do
    one = only(handler(~s|{:transition, "remind", run_at_ms: in_a_week()}|))
    assert one.why == "no worker takes a Flow in this state, also not when the time has come"
    assert one.fix =~ "It runs when the time has come"
  end

  test "retries that are used up may lead to a state of your own" do
    text =
      orders(
        ~s"""
        "charge" => fn job -> if job["ok"], do: :complete, else: {:retry, error: "no"} end,
        "help" => fn _job -> {:fail, "help"} end
        """,
        ~s"""
        def install(client) do
          Flow.policy_set(client, "order", retry: [exhausted_to: "help"])
        end
        """
      )

    assert found(text) == []
    assert "charge -> help | completed | retry" in overview(text)
  end

  test "code without a workflow" do
    report = check("defmodule A do\nend")

    assert Report.text(report) ==
             "no workflow found in 1 file: nothing was checked"
  end
end
