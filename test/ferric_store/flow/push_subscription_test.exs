defmodule FerricStore.Flow.PushSubscriptionTest do
  use ExUnit.Case, async: true

  alias FerricStore.Flow

  test "a subscription that cannot start returns an error to a caller that is not trapping exits" do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listener)
    :ok = :gen_tcp.close(listener)

    caller = self()

    {pid, ref} =
      spawn_monitor(fn ->
        result =
          Flow.open_push_subscription("ferric://127.0.0.1:#{port}", "push-start-failure",
            worker: "w",
            timeout: 1_000
          )

        send(caller, {:opened, result})
      end)

    assert_receive {:opened, {:error, _reason}}, 5_000
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 5_000
  end
end
