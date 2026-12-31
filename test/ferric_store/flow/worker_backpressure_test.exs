defmodule FerricStore.Flow.WorkerBackpressureTest do
  use ExUnit.Case, async: true

  alias FerricStore.Error
  alias FerricStore.Flow.WorkerBackpressure

  test "retries raw and wrapped client_backpressure until the call succeeds" do
    counter = :atomics.new(1, [])

    result =
      WorkerBackpressure.retry(
        fn ->
          case :atomics.add_get(counter, 1, 1) do
            1 -> {:error, :client_backpressure}
            2 -> {:error, %Error{message: ":client_backpressure", raw: :client_backpressure}}
            3 -> "OK"
          end
        end,
        max_retries: 5,
        wait_ms: 1
      )

    assert result == "OK"
    assert :atomics.get(counter, 1) == 3
  end

  test "does not retry non-backpressure errors" do
    counter = :atomics.new(1, [])

    result =
      WorkerBackpressure.retry(
        fn ->
          :atomics.add_get(counter, 1, 1)
          {:error, %Error{message: "timeout", raw: :timeout}}
        end,
        max_retries: 5,
        wait_ms: 1
      )

    assert result == {:error, %Error{message: "timeout", raw: :timeout}}
    assert :atomics.get(counter, 1) == 1
  end

  test "returns the backpressure error once retries are exhausted" do
    counter = :atomics.new(1, [])
    err = {:error, %Error{message: ":client_backpressure", raw: :client_backpressure}}

    result =
      WorkerBackpressure.retry(
        fn ->
          :atomics.add_get(counter, 1, 1)
          err
        end,
        max_retries: 2,
        wait_ms: 1
      )

    assert result == err
    assert :atomics.get(counter, 1) == 3
  end
end
