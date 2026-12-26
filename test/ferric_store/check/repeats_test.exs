defmodule FerricStore.Check.RepeatsTest do
  @moduledoc "FLOW101 and FLOW102: calls to other systems that a second run makes again."

  use ExUnit.Case, async: true

  import FerricStore.Test.Checked

  alias FerricStore.Check.Report

  @call "FLOW101 recommendation charge"
  @key "FLOW102 recommendation charge"
  @own ~S"""
  @url "https://pay.example.com/charges"
  @plain [{"accept", "application/json"}]

  defp keyed(job), do: [{"Idempotency-Key", job["id"]}]
  """
  @mailers """
  defmodule Shop.Mailer do
    use Swoosh.Mailer, otp_app: :shop
  end

  defmodule Shop.OldMailer do
    use Bamboo.Mailer, otp_app: :shop
  end
  """

  # A handler that does this and completes.
  defp run(body, rest \\ ""), do: check(handler(body <> "\n:complete", @own <> rest) <> @mailers)

  test "a known call without a key" do
    for call <- [
          "Req.post(@url, json: %{a: 1})",
          "Req.post!(@url, json: %{a: 1}, headers: %{accept: \"x\"})",
          "Req.patch!(@url, json: %{a: 1}, headers: @plain)",
          "Req.new(base_url: @url) |> Req.post!(url: \"/a\", json: 1)",
          "Req.new(url: @url) |> Req.merge(json: 1) |> Req.post!()",
          "Req.new(url: @url) |> Req.Request.put_header(\"accept\", \"x\") |> Req.post!()",
          "Req.request!(method: :post, url: @url)",
          "Req.request(Req.new(url: @url), method: \"POST\")",
          "Req.new(url: @url) |> Req.Request.put_headers(@plain) |> Req.post!()",
          "Tesla.request(Tesla.client([]), method: :post, url: @url)",
          "@url |> URI.parse() |> then(fn _ -> Req.post!(@url, %{json: 1}) end)",
          "HTTPoison.post(@url, \"{}\")",
          "HTTPoison.post!(@url, \"{}\", @plain, timeout: 5)",
          "HTTPoison.request(:patch, @url, \"{}\", [])",
          "Tesla.post(@url, \"{}\")",
          "Tesla.client([{Tesla.Middleware.BaseUrl, @url}, Tesla.Middleware.JSON]) |> Tesla.post(\"/a\", 1)",
          "Finch.build(:post, @url, @plain, \"{}\") |> Finch.request(MyFinch)",
          ":httpc.request(:post, {@url, [], ~c\"application/json\", \"{}\"}, [], [])",
          ":hackney.request(:post, @url, @plain, \"{}\", [])",
          ":hackney.post(@url, [], \"{}\")",
          "Stripe.PaymentIntent.create(%{amount: 1})",
          "Stripe.Checkout.Session.create(%{amount: 1}, expand: [\"x\"])",
          "Shop.Mailer.deliver(mail(job))",
          "Shop.OldMailer.deliver_later!(mail(job))",
          "Resend.Emails.send(%{to: \"a\"})",
          "ExAws.SES.send_email(%{}, %{}, \"a\") |> ExAws.request()",
          ":gen_smtp_client.send_blocking(mail(job), [])",
          "ExTwilio.Message.create(to: \"1\", from: \"2\", body: \"x\")",
          "Slack.Web.Chat.post_message(\"C1\", \"hi\")"
        ] do
      report = run(call, "defp mail(job), do: job")
      assert found(report) == [@call], call
      assert only(report).fix =~ ~s(job["id"] <> ":charge"), call
    end
  end

  test "a call that is left alone" do
    for call <- [
          "Req.get!(@url)",
          "Req.put!(@url, json: 1)",
          "Req.delete(@url)",
          "Req.request(method: :get, url: @url)",
          "Req.request(method: job[\"method\"], url: @url)",
          "Req.post!(@url, json: 1, headers: keyed(job))",
          "Req.post!(@url, json: 1, headers: [idempotency_key: job[\"id\"]])",
          "Req.post!(@url, json: 1, headers: %{\"x-request-id\" => job[\"id\"]})",
          "Req.post!(@url, json: 1, headers: MyApp.headers(job))",
          "Req.post!(MyApp.client(), json: 1)",
          "Req.post!(@url, MyApp.options(job))",
          "Req.new(url: @url) |> Req.Request.put_header(\"idempotency-key\", job[\"id\"]) |> Req.post!()",
          "Req.new(url: @url) |> MyApp.sign() |> Req.post!()",
          "HTTPoison.get(@url)",
          "HTTPoison.post(@url, \"{}\", keyed(job))",
          "HTTPoison.post(@url, \"{}\", @plain ++ keyed(job))",
          "Tesla.post(MyApp.client(), \"/a\", 1)",
          "Tesla.client([{Tesla.Middleware.Headers, keyed(job)}]) |> Tesla.post(\"/a\", 1)",
          "Tesla.post(@url, \"{}\", headers: keyed(job))",
          "Finch.build(:get, @url) |> Finch.request(MyFinch)",
          "Finch.build(:post, @url, keyed(job), \"{}\") |> Finch.request(MyFinch)",
          ":httpc.request(@url)",
          ":hackney.get(@url)",
          "Stripe.PaymentIntent.create(%{amount: 1}, idempotency_key: job[\"id\"])",
          "Stripe.PaymentIntent.create(%{amount: 1}, MyApp.options(job))",
          "Stripe.PaymentIntent.retrieve(\"pi_1\")",
          "ExAws.S3.put_object(\"a\", \"b\", \"c\") |> ExAws.request()",
          "Elsewhere.Mailer.deliver(job)",
          "MyApp.post(@url)"
        ] do
      assert found(run(call)) == [], call
    end
  end

  test "code that no handler calls is left alone" do
    assert found(run("job", "def other(url), do: Req.post!(url, json: 1)")) == []
  end

  test "the advice fits what the service takes" do
    assert only(run("Stripe.Refund.create(%{})")).fix ==
             ~s(a key makes the second call harmless, so send it: idempotency_key: job["id"] <> ":charge")

    http = only(run("Req.post!(@url, json: 1)"))
    assert http.message == ~s|"charge" calls Req.post!(...\) without an idempotency key|
    assert http.fix =~ ~s(the header {"idempotency-key", job["id"] <> ":charge"})
    assert http.fix =~ "FerricStore.SDK.Flow.effect_reserve/3"

    mail = only(run("Shop.Mailer.deliver(job)"))

    assert mail.message ==
             ~s|"charge" calls Shop.Mailer.deliver(...\), which takes no idempotency key|

    assert mail.fix =~ "you decide what is worse: twice or not at all"
  end

  test "functions of your own are followed" do
    rest = ~S"""
    defp pay(order), do: order |> request() |> Req.post!()
    defp request(order), do: Req.new(url: @url, json: %{id: order["id"]})
    defp by_id(number), do: Req.post!(@url, json: number)
    defp blind(), do: Req.post!(@url, json: 1)
    """

    assert only(run("pay(job)", rest)).fix =~ ~s(order["id"] <> ":charge")
    assert only(run(~s|by_id(job["id"])|, rest)).fix =~ ~s(number <> ":charge")

    assert only(run("blind()", rest)).fix =~
             "Make the key in the handler and hand it to this function"
  end

  test "a function of your own that takes a key and gets none" do
    rest = ~S"""
    def pay(id, idempotency_key \\ nil), do: Req.post!(@url, headers: %{"idempotency-key" => idempotency_key})
    def send(id, opts \\ []), do: Stripe.Refund.create(%{id: id}, idempotency_key: opts[:idempotency_key])
    def ask(method, opts), do: Req.request(method: method, headers: [{"idempotency-key", opts[:idempotency_key]}])
    """

    for call <- [~s|pay(job["id"]\)|, ~s|send(job["id"]\)|, ~s|send(job["id"], expand: true\)|] do
      assert found(run(call, rest)) == [@call], call
    end

    for call <- [
          ~s|pay(job["id"], job["id"]\)|,
          ~s|send(job["id"], idempotency_key: job["id"]\)|,
          ~s|send(job["id"], MyApp.options()\)|,
          "ask(:get, [])"
        ] do
      assert found(run(call, rest)) == [], call
    end
  end

  test "what a step runs can run twice" do
    for run <- ["fn -> Req.post!(@url, json: 1) end", "&pay/0"] do
      text =
        orders(
          """
          "charge" => fn job ->
            {job, id} = Workflow.step(orders, job, name: "a", to_state: "charged", run: #{run})
            Workflow.complete(orders, job["id"], result: id)
          end,
          "charged" => fn _job -> :complete end
          """,
          @own <> "defp pay, do: Req.post!(@url, json: 1)"
        )

      assert found(text) == [@call], run
    end
  end

  test "calls after a reservation are left alone" do
    body = """
    {:ok, effect} = FerricStore.SDK.Flow.effect_reserve(client, %{
      id: job["id"], effect_key: "mail", idempotency_key: job["id"] <> ":mail"})

    if effect["decision"] == "reserved", do: Shop.Mailer.deliver(job)
    """

    assert found(run(body)) == []
  end

  test "a state that comes again needs the round in the key" do
    text =
      orders(
        ~s"""
        "charge" => fn _job ->
          Req.post!(@url, json: 1)
          {:transition, "wait"}
        end,
        "wait" => fn job -> if job["x"], do: {:transition, "charge"}, else: :complete end
        """,
        @own
      )

    assert only(text).fix =~ ~s(A Flow can come to "charge" again: add the number of the round)
  end

  test "a call in a loop needs the item in the key" do
    for loop <- [
          "for item <- job[\"items\"], do: Req.post!(@url, json: item)",
          "Enum.each(job[\"items\"], fn item -> Req.post!(@url, json: item) end)",
          "Enum.each(job[\"items\"], &Req.post!(@url, json: &1))",
          "Enum.each(job[\"items\"], &pay/1)",
          "job[\"items\"] |> Task.async_stream(&pay(&1)) |> Stream.run()"
        ] do
      one = only(run(loop, "defp pay(item), do: Req.post!(@url, json: item)"))
      assert one.fix =~ "This runs in a loop", loop
    end

    once = "Task.async(fn -> Req.post!(@url, json: 1) end)"
    refute only(run(once)).fix =~ "This runs in a loop"
  end

  test "two calls of a state need two keys" do
    report = run("Req.post!(@url, json: 1)\nReq.post!(@url, json: 2)")
    assert found(report) == [@call, @call]
    assert Enum.all?(report.diagnostics, &(&1.fix =~ "give each a key of its own"))
  end

  test "ids are unique only in their partition" do
    start =
      ~s|def start(w, tenant), do: Flow.create(w, "1", type: "order", state: "charge", partition_key: tenant)|

    assert only(run("Req.post!(@url, json: 1)", start)).fix =~
             ~s(job["partition_key"] <> ":" <> job["id"] <> ":charge")
  end

  test "one line that several states reach is told once" do
    text =
      orders(
        ~s"""
        "charge" => fn job -> tell(job, "ship"\) end,
        "ship" => fn job -> tell(job, "done"\) end,
        "done" => fn _job -> :complete end
        """,
        @own <>
          """
          defp tell(job, next) do
            Req.post!(@url, json: job["id"])
            {:transition, next}
          end
          """
      )

    one = only(text)
    assert one.message =~ ~s|without an idempotency key (also in "ship"\)|
    assert one.fix =~ "More than one state comes here"
  end

  test "a key that is new each time" do
    for key <- [
          "Ecto.UUID.generate()",
          "UUID.uuid4()",
          "Uniq.UUID.uuid7()",
          "System.system_time(:millisecond)",
          "to_string(System.unique_integer())",
          "DateTime.utc_now() |> DateTime.to_iso8601()",
          "\"charge-\#{:rand.uniform(100)}\"",
          "Base.encode16(:crypto.strong_rand_bytes(8))",
          "job[\"id\"] <> \":\" <> to_string(job[\"attempts\"])",
          "job[\"lease_token\"]",
          "own_key()"
        ] do
      rest = "defp own_key, do: Ecto.UUID.generate()"

      for call <- [
            "Stripe.Refund.create(%{}, idempotency_key: KEY)",
            "key = KEY\nReq.post!(@url, headers: %{\"idempotency-key\" => key})",
            "headers = [{\"Idempotency-Key\", KEY}]\nHTTPoison.post(@url, \"{}\", headers)",
            "Req.new(url: @url) |> Req.Request.put_header(\"idempotency-key\", KEY) |> Req.post!()",
            "MyApp.pay(1, idempotency_key: KEY)"
          ] do
        call = String.replace(call, "KEY", key)
        assert found(run(call, rest)) == [@key], call
      end
    end

    one = only(run("Stripe.Refund.create(%{}, idempotency_key: Ecto.UUID.generate())"))

    assert one.message ==
             ~s|"charge" makes an idempotency key with Ecto.UUID.generate(\), which is another one on each run|

    assert one.fix == ~s(make the key of what stays the same: job["id"] <> ":charge")
  end

  test "a key that stays the same" do
    for key <- [
          "job[\"id\"]",
          "\"\#{job[\"id\"]}:charge\"",
          "Base.encode16(:crypto.hash(:sha256, job[\"id\"]))",
          "job[\"values\"][\"key\"]",
          "MyApp.key(job)",
          "\"fixed\"",
          "Enum.join([job[\"id\"], \"charge\"], \":\")",
          "MyApp.key(fn -> Ecto.UUID.generate() end)",
          "MyApp.key(&Ecto.UUID.generate/0)"
        ] do
      assert found(run("Stripe.Refund.create(%{}, idempotency_key: #{key})")) == [], key
    end

    stored = """
    "charge" => fn job ->
      {job, key} =
        Workflow.step(client, job, name: "key", to_state: "keyed", run: &Ecto.UUID.generate/0)

      Stripe.Refund.create(%{}, idempotency_key: key)
      Workflow.complete(client, job["id"])
    end,
    "keyed" => fn _job -> {:fail, "the key is lost"} end
    """

    assert found(orders(stored)) == []
    assert found(run("MyApp.log(Ecto.UUID.generate(), DateTime.utc_now())")) == []
  end

  test "a call that two states make in other ways is one call" do
    text =
      orders(
        ~s"""
        "charge" => fn job ->
          pay(job)
          {:transition, "ship"}
        end,
        "ship" => fn job ->
          Enum.each(job["items"], fn _item -> pay(job) end)
          :complete
        end
        """,
        @own <> "defp pay(_job), do: Req.post!(@url, json: 1)"
      )

    one = only(text)
    assert one.message =~ ~s|(also in "ship"\)|
    assert one.fix =~ "This runs in a loop"
  end

  test "what a caller makes is told once" do
    rest =
      "defp pay(id, idempotency_key), do: Stripe.Refund.create(%{id: id}, idempotency_key: idempotency_key)"

    report = run("pay(job[\"id\"], Ecto.UUID.generate())", rest)
    assert found(report) == [@key]
    assert only(report).line == 8
  end

  test "a recommendation can be kept quiet, and fails no run" do
    report =
      run("# flow: ignore FLOW101 the shop looks for a second one\nReq.post!(@url, json: 1)")

    assert found(report) == []
    assert report.suppressed == 1
    assert Report.count(run("Req.post!(@url, json: 1)"), :error) == 0
  end
end
