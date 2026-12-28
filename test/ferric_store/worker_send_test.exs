defmodule FerricStore.Flow.WorkerSendTest do
  use ExUnit.Case, async: true

  alias FerricStore.Error
  alias FerricStore.Flow.WorkerSend

  for reason <- [:client_backpressure, :connection_backpressure] do
    test "makes a call again that the client did not send: #{reason}" do
      call = answers([{:error, unquote(reason)}, {:error, %Error{raw: unquote(reason)}}, "OK"])

      assert WorkerSend.until_sent(call) == "OK"
      assert calls() == 3
    end
  end

  test "gives back what the server says, and an answer that never came, at the first time" do
    for answer <- [
          {:error, %Error{raw: %{"message" => "ERR stale flow lease"}}},
          {:error, %Error{raw: :timeout}},
          {:error, :client_closed},
          %{"id" => "a"}
        ] do
      assert WorkerSend.until_sent(answers([answer])) == answer
      assert calls() == 1
    end
  end

  test "ends with the refusal when the client stays full" do
    started = System.monotonic_time(:millisecond)
    refused = {:error, %Error{raw: :client_backpressure}}

    assert WorkerSend.until_sent(fn -> refused end, patience_ms: 40) == refused
    assert System.monotonic_time(:millisecond) - started < 1_000
  end

  defp answers(answers) do
    test = self()
    {:ok, left} = Agent.start_link(fn -> answers end)

    fn ->
      send(test, :called)
      Agent.get_and_update(left, fn [answer | left] -> {answer, left} end)
    end
  end

  defp calls(count \\ 0) do
    receive do
      :called -> calls(count + 1)
    after
      0 -> count
    end
  end
end
