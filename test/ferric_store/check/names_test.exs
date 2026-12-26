defmodule FerricStore.Check.NamesTest do
  @moduledoc "The same workflow, written in the ways that people write Elixir."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  @told ["FLOW001 error charge"]

  # Every one of these has a handler that goes to "shipp".
  defp assert_told(texts) do
    for text <- texts do
      assert found(text) == @told, text
      assert found(String.replace(text, "shipp", "ship")) == [], text
    end
  end

  test "names of the modules of the SDK" do
    worker = ~s|workflow: orders, handlers: %{
      "charge" => fn _job -> {:transition, "shipp"} end,
      "ship" => fn _job -> :complete end
    }|

    assert_told([
      """
      defmodule Shop do
        def start(client) do
          orders = FerricStore.Workflow.new(client, "order", initial_state: "charge")
          FerricStore.Workflow.Worker.start_link(#{worker})
        end
      end
      """,
      """
      defmodule Shop do
        alias FerricStore.Workflow
        alias FerricStore.Workflow.Worker, as: Runner

        def start(client) do
          orders = Workflow.new(client, "order", initial_state: "charge")
          Runner.start_link(#{worker})
        end
      end
      """,
      """
      defmodule Shop do
        alias FerricStore.{Queue, Workflow.Worker}
        alias FerricStore, as: Store
        require Logger

        def start(client) do
          orders = Store.Workflow.new(client, "order", initial_state: "charge")
          Supervisor.start_link([{Worker, #{worker}}], strategy: :one_for_one)
        end
      end
      """,
      """
      defmodule Shop do
        import FerricStore.Workflow, only: [new: 3]
        import FerricStore.Workflow.Worker

        def start(client) do
          orders = new(client, "order", initial_state: "charge")
          start_link(#{worker})
        end
      end
      """,
      """
      defmodule Shop do
        def start(client) do
          alias FerricStore.Workflow, as: W
          orders = client |> W.new("order", initial_state: "charge")
          [#{worker}] |> W.Worker.start_link()
        end
      end
      """,
      """
      defmodule Shop do
        def children(client) do
          orders = FerricStore.Workflow.new(client, "order", [initial_state: "charge"])
          options = [#{worker}]
          [Supervisor.child_spec({FerricStore.Workflow.Worker, options}, id: :orders)]
        end
      end
      """
    ])
  end

  test "handlers and helpers in other modules" do
    make = fn steps, handler ->
      """
      defmodule Shop.Orders do
        alias FerricStore.Workflow
        alias __MODULE__.Steps
        alias Shop.Orders.{Names, Steps}

        def child_spec(client) do
          orders = Workflow.new(client, "order", initial_state: "charge")
          {Workflow.Worker, workflow: orders, handlers: %{"charge" => #{handler}, "ship" => &Steps.ship/1}}
        end

        defmodule Names do
          @moduledoc false
          def next, do: "shipp"
        end

        defmodule Steps do
          alias Shop.Orders.Names
          def ship(_job), do: :complete
          #{steps}
        end
      end
      """
    end

    assert_told([
      make.("def charge(_job), do: {:transition, Names.next()}", "&Steps.charge/1"),
      make.("def charge(_job), do: {:transition, Names.next}", "&(Steps.charge(&1))"),
      make.(
        "def charge(job, _more), do: go(job)\ndefp go(_job), do: {:transition, \"shipp\"}",
        "&Steps.charge(&1, 1)"
      ),
      make.(
        "def charge(job) when is_map(job), do: {:transition, \"shipp\"}",
        "fn job -> Steps.charge(job) end"
      ),
      make.("def charge(_job, to \\\\ \"shipp\"), do: {:transition, to}", "&Steps.charge/1"),
      make.(
        ~s|def charge(%{"id" => id} = job) when id != nil and is_map(job), do: next(id)\n| <>
          ~s|defp next(_), do: {:transition, "shipp"}|,
        "&__MODULE__.Steps.charge/1"
      ),
      make.(
        "import Shop.Orders.Names\ndef charge(_job), do: {:transition, next()}",
        "&Steps.charge/1"
      ),
      make.(
        "import Shop.Orders.Names, only: [next: 0]\ndef charge(_job), do: {:transition, next()}",
        "&Steps.charge/1"
      )
    ])
  end

  test "ways to write a name" do
    rest = ~S"""
    @names ~w(charge shipp)
    @states [first: "charge", next: "shipp"]
    @prefix "shipp"
    def name(:next), do: "shipp"
    def name(_other), do: "charge"
    def state(job) do
      _id = job["id"]
      case job["size"] do
        1 -> "shipp"
        _more -> "ship"
      end
    end
    """

    make = fn body ->
      orders(~s("charge" => fn job ->\n#{body}\nend, "ship" => fn _job -> :complete end), rest)
    end

    assert_told(
      Enum.map(
        [
          "{:transition, name(:next)}",
          "{:transition, @states[:next]}",
          "{:transition, Keyword.get(@states, :next)}",
          "{:transition, Keyword.fetch!(@states, :next)}",
          "{:transition, \"\" <> \"shipp\"}",
          "{:transition, @prefix <> \"\"}",
          "{:transition, \"\#{@prefix}\"}",
          "{:transition, state(job)}",
          "%{next: next} = %{next: \"shipp\"}\n{:transition, next}",
          "{next, _time} = {\"shipp\", 5}\n{:transition, next}",
          "next = first = \"shipp\"\nMyApp.log(first)\n{:transition, next}",
          "next = \"charge\"\nMyApp.log(next)\nnext = \"shipp\"\n{:transition, next}",
          "{:transition, \"shipp\"} |> tap(&MyApp.log/1)",
          "answer = {:transition, \"shipp\"}\nIO.inspect(answer)",
          "{:transition, (if job[\"x\"], do: \"ship\", else: \"shipp\")}",
          "{:transition, (with 1 <- job[\"x\"], do: \"ship\", else: (_ -> \"shipp\"))}",
          "{:transition, \"shipp\", [values: %{\"a\" => 1}, run_at_ms: nil]}"
        ],
        make
      )
    )
  end

  test "a table that is asked for a key from elsewhere" do
    text =
      handler(~s|{:transition, Map.get(%{"a" => "lost"}, job["x"], "shipp"\)}|)

    assert found(text) == ["FLOW001 warning charge", "FLOW001 warning charge"]
  end

  test "words of a list" do
    text =
      orders(
        ~S"""
        "charge" => fn _job -> {:transition, "shipp"} end,
        "ship" => fn _job -> :complete end
        """,
        ~S"""
        @leaves ~w(shipp)
        def paid(client, id),
          do: Flow.signal(client, id, signal: "x", if_state: @leaves, transition_to: "ship")
        """
      )

    assert found(text) == []
    assert found(String.replace(text, "~w(shipp)", "~w(ships)")) == @told
  end

  test "code that makes other code is left alone" do
    for text <- [
          "defmodule A do\n  defmacro b(c) do\n    quote do: unquote(c)\n  end\nend",
          "defmodule A do\n  defimpl Inspect, for: B do\n    def inspect(_a, _b), do: \"\"\n  end\nend",
          "defprotocol A do\n  def b(c)\nend",
          "defmodule A do\n  for name <- [:a, :b] do\n    def unquote(name)(), do: unquote(name)\n  end\nend",
          "defmodule A do\n  defdelegate b(c), to: C\nend",
          "defmodule A do\n  def b(<<c::binary-size(4), d::rest>>), do: {c, d}\nend",
          "defmodule :a do\n  def b, do: :c\nend",
          "import Config\nconfig :a, b: 1",
          "IO.puts(\"a\")",
          "[1, 2]",
          ""
        ] do
      assert found(text) == [], text
    end
  end

  test "handlers that take apart what they get" do
    for head <- [
          "%{\"id\" => id}",
          "%{\"id\" => id} = _job",
          "%{\"id\" => id, \"payload\" => <<_first, _rest::binary>>}",
          "%{\"id\" => id, \"payload\" => [_a | _b]}"
        ] do
      text =
        orders(~s|"charge" => fn #{head} -> Stripe.Refund.create(%{id: id}\)\n:complete end|)

      assert only(text).fix =~ ~s(idempotency_key: id <> ":charge"), head
    end
  end

  test "a job that has no name yet" do
    for head <- ["_job", "_", "_job = _more"] do
      text = orders(~s|"charge" => fn #{head} -> Stripe.Refund.create(%{}\)\n:complete end|)
      assert only(text).fix =~ ~s(idempotency_key: job["id"] <> ":charge"), head
    end
  end

  test "SQL that is put together" do
    for sql <- [
          ~S|"UPDATE a " <> "SET n = n + 1"|,
          ~S|"UPDATE #{@table} SET n = n + 1"|,
          ~S|@change <> " WHERE id = $1"|
        ] do
      text =
        handler(
          "Shop.Repo.query!(#{sql})\n:complete",
          ~s|@table "a"\n@change "UPDATE a SET n = n + 1"|
        )

      assert found(text) == ["FLOW103 recommendation charge"], sql
    end
  end

  test "jobs that are waited for" do
    text =
      handler("""
      Stripe.Refund.create(%{})
      receive do
        :done -> :complete
        {:error, reason} -> {:fail, reason}
      after
        1000 -> {:retry, error: "no answer"}
      end
      """)

    assert overview(text) == ["charge -> completed | failed | retry"]
  end
end
