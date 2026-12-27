defmodule FerricStore.Check.SQLTest do
  @moduledoc "FLOW103: changes of a database that are not safe to repeat."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  alias FerricStore.Check.SQL
  alias FerricStore.Check.SQL.Statement

  @found ["FLOW103 recommendation charge"]
  @own ~S'''
  @add "UPDATE a SET n = n + 1"

  defp new?(job), do: SAVE.num_rows == 1
  defp take, do: TAKE
  defp add_one(repo), do: repo.query!(@add)
  '''
  @save ~S'''
  Shop.Repo.query!("INSERT INTO done (key) VALUES ($1) ON CONFLICT DO NOTHING", [job["id"]])
  '''
  @take ~s|Shop.Repo.query!("UPDATE accounts SET balance = balance - 100")|
  @inc "Shop.Repo.update_all(from(a in Account, where: a.id == 1), inc: [balance: -100])"

  defp run(body), do: check(handler(fill(body) <> "\n:complete", fill(@own)))

  defp fill(text) do
    text
    |> String.replace("SAVE", String.trim(@save))
    |> String.replace("TAKE", @take)
    |> String.replace("INC", @inc)
  end

  defp sql(statement), do: run("Shop.Repo.query!(#{inspect(statement)}, [])")

  test "a change by an amount" do
    for statement <- [
          "UPDATE accounts SET balance = balance - 100 WHERE id = $1",
          "update accounts set balance=balance+$1 where id=$2",
          "UPDATE accounts SET balance = $1 + balance",
          "UPDATE accounts AS a SET balance = a.balance - $1 WHERE a.id = $2",
          "UPDATE bank.accounts SET note = 'x', balance = accounts.balance - 1",
          ~s(UPDATE "accounts" SET "balance" = "balance" - 1),
          "UPDATE accounts SET balance = COALESCE(balance, 0) + 1",
          "UPDATE accounts SET balance = (balance - 1)",
          "UPDATE stock SET pieces = pieces - 1 WHERE id = 7 AND pieces > 0",
          "WITH old AS (SELECT 1) UPDATE accounts SET balance = balance - 1",
          "-- take the money\nUPDATE accounts\nSET\n  balance = balance - 1",
          "SELECT 1; UPDATE accounts SET balance = balance - 1",
          "INSERT INTO n (k, n) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = n.n + EXCLUDED.n",
          "INSERT INTO n (k, n) VALUES (1, 1) ON DUPLICATE KEY UPDATE n = n + 1"
        ] do
      report = sql(statement)
      assert found(report) == @found, statement
      assert only(report).fix =~ "in the same transaction, first INSERT the key job[\"id\"]"
      refute only(report).message =~ ~s(can "charge")
    end
  end

  test "an INSERT is a question" do
    for statement <- [
          "INSERT INTO payments (total) VALUES ($1)",
          "insert into shop.payments values ($1) returning id",
          "INSERT INTO payments SELECT * FROM carts",
          "INSERT INTO payments (text) VALUES ('ON CONFLICT DO NOTHING')",
          "INSERT INTO payments (text) VALUES (1) -- ON CONFLICT DO NOTHING"
        ] do
      report = sql(statement)
      assert found(report) == @found, statement
      assert only(report).message =~ ~s(can "charge" add a second row to payments?)
      assert only(report).fix =~ "ON CONFLICT DO NOTHING"
    end
  end

  test "SQL that is left alone" do
    for statement <- [
          "UPDATE orders SET state = 'paid' WHERE id = $1",
          "UPDATE orders SET total = price + tax",
          "UPDATE orders SET note = 'n = n + 1'",
          "UPDATE orders SET total = (SELECT sum(total) + 1 FROM lines)",
          "UPDATE orders SET seen = GREATEST(seen, $1)",
          # The second run finds no such row any more.
          "UPDATE a SET balance = balance - 1, state = 'paid' WHERE id = 7 AND state = 'open'",
          "UPDATE a SET balance = balance - 1, paid_at = now() WHERE id = 7 AND paid_at IS NULL",
          "INSERT INTO payments (id) VALUES ($1) ON CONFLICT DO NOTHING",
          "INSERT INTO payments (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n",
          "INSERT OR IGNORE INTO payments VALUES ($1)",
          "INSERT IGNORE INTO payments VALUES ($1)",
          "REPLACE INTO payments VALUES ($1)",
          "INSERT INTO payments SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM payments WHERE id = 1)",
          "WITH new AS (INSERT INTO done VALUES (1) ON CONFLICT DO NOTHING RETURNING 1) " <>
            "UPDATE a SET n = n + 1 FROM new",
          "DELETE FROM carts WHERE id = $1",
          "SELECT total + 1 FROM orders",
          "insert the card",
          "UPDATE",
          "INSERT INTO",
          "'",
          "",
          "é = 'ü'"
        ] do
      assert found(sql(statement)) == [], statement
    end
  end

  test "a statement is read by its parts" do
    text =
      "INSERT INTO `a` VALUES (1); update only [b] set [n] = [n] * 2; select 1;" <>
        " MERGE INTO c USING d ON 1 = 1; insert into c values (1)"

    assert SQL.statements(text) == [
             %Statement{verb: "insert", table: "a"},
             %Statement{verb: "update", table: "b", change: "[n] = [n] * 2"},
             %Statement{verb: "insert", table: "c"}
           ]
  end

  test "where SQL is read" do
    for body <- [
          "Shop.Repo.query(@add)",
          "Shop.Repo.query!(@add, [1])",
          "Ecto.Adapters.SQL.query!(Shop.Repo, @add, [])",
          "Postgrex.query!(conn, @add, [])",
          "Postgrex.prepare_execute(conn, \"name\", @add, [])",
          "MyXQL.query(conn, @add, [])",
          "Shop.Repo.query!(\"\"\"\nUPDATE a\nSET n = n + 1\n\"\"\")",
          "Shop.Repo.query!(~s(UPDATE a SET n = n + 1))",
          "Shop.Repo.transaction(fn -> Shop.Repo.query!(@add) end)",
          "text = @add\nShop.Repo.query!(text)"
        ] do
      assert found(run(body)) == @found, body
    end

    for body <- [
          "MyApp.log(@add)",
          "Shop.Repo.query!(\"UPDATE \#{table} SET n = n + 1\")",
          "Shop.Repo.query!(MyApp.text())"
        ] do
      assert found(run(body)) == [], body
    end
  end

  test "a change with Ecto" do
    for {body, what} <- [
          {"INC", "Account by an amount: inc: [balance: -100]"},
          {"Account |> where(id: 1) |> Shop.Repo.update_all(inc: [balance: 1])",
           "Account by an amount: inc: [balance: 1]"},
          {"Shop.Repo.update_all(from(a in Account, update: [inc: [balance: 1]]), [])",
           "Account by an amount: inc: [balance: 1]"},
          {"Ecto.Multi.new() |> Ecto.Multi.update_all(:a, Account, inc: [n: 1]) |> Shop.Repo.transaction()",
           "Account by an amount: inc: [n: 1]"},
          {"Shop.Repo.insert!(%Count{n: 1}, on_conflict: [inc: [n: 1]], conflict_target: :id)",
           "Count by an amount: inc: [n: 1]"},
          {"a = Shop.Repo.get!(Account, 1)\na |> Ecto.Changeset.change(balance: a.balance - 100) |> Shop.Repo.update!()",
           "Account by an amount: balance: a.balance - 100"},
          {"a = Shop.Repo.get!(Account, 1)\nset = Account.changeset(a, %{balance: a.balance - 100})\nShop.Repo.update(set)",
           "Account by an amount: balance: a.balance - 100"},
          {"a = Shop.Repo.get!(Account, 1)\na |> Ecto.Changeset.change() |> Ecto.Changeset.put_change(:n, a.n + 1) |> Shop.Repo.update()",
           "Account by an amount: n: a.n + 1"}
        ] do
      report = run(body)
      assert found(report) == @found, body
      assert only(report).message == ~s("charge" changes #{what}), body
      assert only(report).fix =~ "Repo.insert_all(..., on_conflict: :nothing)"
    end
  end

  test "Ecto that is left alone" do
    for body <- [
          "Shop.Repo.insert!(%Order{id: job[\"id\"]})",
          "Shop.Repo.update_all(Account, set: [balance: 1])",
          "a = Shop.Repo.get!(Account, 1)\na |> Ecto.Changeset.change(total: a.price + a.tax) |> Shop.Repo.update!()",
          "Shop.Repo.insert_all(\"done\", [%{key: job[\"id\"]}], on_conflict: :nothing)",
          "Shop.Repo.delete_all(Account)",
          # The second run finds no such row any more.
          "Account |> where(id: 1, state: :open) |> Shop.Repo.update_all(inc: [n: 1], set: [state: :paid])",
          """
          Shop.Repo.update_all(from(a in Account, where: a.id == 1 and a.state == :open),
            inc: [balance: -100], set: [state: :paid])
          """,
          # The second run sees that it was done.
          """
          a = Shop.Repo.get!(Account, 1)
          if a.state == :open, do: Shop.Repo.update_all(Account, inc: [n: 1], set: [state: :paid])
          """,
          """
          a = Shop.Repo.get!(Account, 1)
          if a.state == :open do
            a |> Ecto.Changeset.change(balance: a.balance - 100, state: :paid) |> Shop.Repo.update!()
          end
          """
        ] do
      assert found(run(body)) == [], body
    end
  end

  test "code that does what the advice says" do
    for body <- [
          "if SAVE.num_rows == 1, do: TAKE",
          "case SAVE do\n  %{num_rows: 1} -> TAKE\n  _old -> nil\nend",
          "%{num_rows: added} = SAVE\nif added == 1, do: TAKE",
          "if new?(job), do: take()",
          "fresh = new?(job)\nif fresh do\n  take()\nend",
          "Shop.Repo.transaction(fn -> if SAVE.num_rows == 1, do: INC end)",
          """
          Shop.Repo.transaction(fn ->
            {added, _rows} = Shop.Repo.insert_all("done", [%{key: job["id"]}], on_conflict: :nothing)
            if added == 1, do: INC
          end)
          """,
          "with {:ok, _row} <- Shop.Repo.insert(Done.changeset(%Done{}, %{key: job[\"id\"]})), do: INC",
          "Shop.Repo.transaction(fn ->\n  Shop.Repo.insert!(%Done{key: job[\"id\"]})\n  INC\nend)",
          """
          Ecto.Multi.new()
          |> Ecto.Multi.insert(:done, %Done{key: job["id"]})
          |> Ecto.Multi.update_all(:take, Account, inc: [balance: -100])
          |> Shop.Repo.transaction()
          """,
          # It looks for the key first.
          """
          if Shop.Repo.get(Done, job["id"]) == nil do
            Shop.Repo.insert!(%Done{key: job["id"]})
            INC
          end
          """,
          """
          if not Shop.Repo.exists?(from d in Done, where: d.key == ^job["id"]) do
            Shop.Repo.insert(%Done{key: job["id"]})
            INC
          end
          """
        ] do
      assert found(run(body)) == [], body
    end
  end

  test "a key that protects nothing" do
    for body <- [
          "SAVE\nTAKE",
          "SAVE\nif job[\"payload\"], do: TAKE",
          "TAKE\nif new?(job), do: job",
          "if new?(job), do: job\nTAKE",
          "take()\nif new?(job), do: take()",
          "a = Shop.Repo.get!(Account, 1)\nif a.balance > 100, do: INC",
          "a = Shop.Repo.get!(Account, 1)\nif a.name, do: Shop.Repo.update_all(Account, inc: [n: 1], set: [at: 1])",
          "Account |> where(id: 1) |> Shop.Repo.update_all(inc: [n: 1], set: [state: :paid])",
          "Shop.Repo.update_all(from(a in Account, update: [inc: [n: 1], set: [state: :paid]]), [])",
          "if Shop.Repo.get(Done, 1), do: job\nINC"
        ] do
      assert found(run(body)) == @found, body
    end
  end
end
