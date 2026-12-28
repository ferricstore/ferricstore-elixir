defmodule FerricStore.Flow.WorkerSend do
  @moduledoc false

  # What a worker has to tell the server about a job: that it is done, failed or
  # given back.
  #
  # A client at its limit refuses a call before it sends it, and a client over
  # HTTP/1.1 is at its limit with one request. The handler has returned, so
  # nobody else would ask again, and the job would run a second time when its
  # lease ends. So this asks again, no longer than such a lease.

  alias FerricStore.Error
  alias FerricStore.Flow.LeaseKeeper

  @patience_ms 30_000
  @longest_pause_ms 10

  @doc """
  Returns what `call` answers. A call that the client did not send is made again, for up to
  `:patience_ms`, and goes before the extensions of `:leases`, which are those of the calling
  handler unless given.
  """
  @spec until_sent((-> answer), keyword()) :: answer when answer: term()
  def until_sent(call, opts \\ []) do
    answer = call.()

    if unsent?(answer) do
      deadline = now_ms() + Keyword.get(opts, :patience_ms, @patience_ms)
      leases = Keyword.get_lazy(opts, :leases, &LeaseKeeper.carried/0)
      LeaseKeeper.ahead(leases, fn -> again(call, answer, deadline, 1) end)
    else
      answer
    end
  end

  defp again(call, refusal, deadline, pause_ms) do
    if now_ms() + pause_ms < deadline do
      receive do
      after
        pause_ms -> :ok
      end

      answer = call.()

      if unsent?(answer),
        do: again(call, answer, deadline, min(pause_ms * 2, @longest_pause_ms)),
        else: answer
    else
      refusal
    end
  end

  defp unsent?({:error, %Error{raw: reason}}), do: unsent?({:error, reason})

  defp unsent?({:error, reason}),
    do: reason in [:client_backpressure, :connection_backpressure]

  defp unsent?(_answer), do: false

  defp now_ms, do: System.monotonic_time(:millisecond)
end
