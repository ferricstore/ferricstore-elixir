defmodule FerricStore.Queue.WorkerDrain do
  @moduledoc false

  # A drain asked of a running worker: claim no more, hand back what has not
  # started, let running handlers go on until the deadline, then hand back
  # theirs too.
  #
  # A worker is busy with a batch most of the time, so the request is a plain
  # message that its batch loop looks for between jobs, not a GenServer call.
  #
  # A supervisor that ends the worker starts the same: the worker traps exits, so
  # that its parent's `{:EXIT, parent, reason}` waits in its mailbox. The worker
  # sends it to itself again when all is handed back, and ends with it.

  alias FerricStore.{Flow, LoginExpiringEvent, RequestLimits}
  alias FerricStore.Flow.{LeaseKeeper, LoginKeeper, WorkerBackpressure}

  @default_timeout 25_000
  @max_timeout 4_294_967_295
  @max_reason_bytes 64
  @max_items RequestLimits.max_batch_items()
  # For what a stopping worker does besides waiting for its handlers.
  @shutdown_margin 10_000

  @enforce_keys [:reply_to, :reason, :deadline]
  defstruct [
    :reply_to,
    :reason,
    :deadline,
    :ended,
    :login_expiring,
    released: 0,
    timed_out: false,
    error: nil
  ]

  @type t :: %__MODULE__{}
  @type shutdown :: %{parent: pid() | nil, timeout: timeout()}
  @type result ::
          {:ok, %{released: non_neg_integer(), timed_out: boolean()}} | {:error, term()}

  @spec request(pid(), keyword()) :: result()
  def request(worker, opts) when is_pid(worker) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)
    reason = Keyword.get(opts, :reason, "drain")

    cond do
      not valid_timeout?(timeout) -> {:error, {:invalid_option, :timeout, timeout}}
      not valid_reason?(reason) -> {:error, {:invalid_option, :reason, reason}}
      true -> send_and_wait(worker, timeout, reason)
    end
  end

  @doc "The drain waiting in the caller's mailbox, if there is one."
  @spec pending(shutdown() | nil) :: t() | nil
  def pending(shutdown) do
    parent = parent(shutdown)

    receive do
      {:EXIT, ^parent, _reason} = ended ->
        shutdown(shutdown, ended)

      {:ferricstore_worker_drain, request} ->
        accept(request)

      {:ferricstore_login_expiring, %LoginExpiringEvent{} = event} ->
        login_expiring(shutdown, event)
    after
      0 -> nil
    end
  end

  @doc "How long handlers may go on when a supervisor ends their worker."
  @spec shutdown_timeout(keyword()) :: {:ok, timeout()} | {:error, term()}
  def shutdown_timeout(opts) do
    timeout = Keyword.get(opts, :drain_timeout, @default_timeout)

    if valid_timeout?(timeout),
      do: {:ok, timeout},
      else: {:error, {:invalid_option, :drain_timeout, timeout}}
  end

  @doc """
  The `:shutdown` of a worker's child specification: long enough for a claim that
  waits at the server, the handlers, and what the worker says to the server after.
  """
  @spec child_shutdown(term()) :: timeout()
  def child_shutdown(opts) do
    with true <- Keyword.keyword?(opts),
         {:ok, timeout} when is_integer(timeout) <- shutdown_timeout(opts) do
      min(timeout + claim_wait(opts) + @shutdown_margin, @max_timeout)
    else
      _endless_or_invalid -> :infinity
    end
  end

  defp claim_wait(opts) do
    claim_opts = Keyword.get(opts, :claim_opts, [])

    with true <- Keyword.keyword?(claim_opts),
         ms when is_integer(ms) and ms > 0 <- Keyword.get(claim_opts, :block_ms) do
      ms
    else
      _none_or_invalid -> 0
    end
  end

  @doc "What the caller, a worker that starts, does when its parent ends it."
  @spec shutdown_plan(timeout()) :: shutdown()
  def shutdown_plan(timeout) do
    Process.flag(:trap_exit, true)

    parent =
      case Process.get(:"$ancestors") do
        [parent | _ancestors] when is_pid(parent) -> parent
        [name | _ancestors] when is_atom(name) -> Process.whereis(name)
        _none -> nil
      end

    %{parent: parent, timeout: timeout}
  end

  @spec parent(shutdown() | nil) :: pid() | :none
  def parent(%{parent: parent}) when is_pid(parent), do: parent
  def parent(_none), do: :none

  @spec shutdown(shutdown(), tuple()) :: t()
  def shutdown(%{timeout: timeout}, ended) do
    deadline = if timeout == :infinity, do: :infinity, else: now_ms() + timeout
    %__MODULE__{reply_to: nil, reason: "shutdown", deadline: deadline, ended: ended}
  end

  @spec login_expiring(shutdown() | nil, LoginExpiringEvent.t()) :: t()
  def login_expiring(shutdown, %LoginExpiringEvent{} = event) do
    timeout =
      if is_map(shutdown),
        do: Map.get(shutdown, :timeout, @default_timeout),
        else: @default_timeout

    deadline = if timeout == :infinity, do: :infinity, else: now_ms() + timeout

    %__MODULE__{
      reply_to: nil,
      reason: "login_expiring",
      deadline: deadline,
      login_expiring: {:pending, event}
    }
  end

  @spec notify_login_expiring(t(), (LoginExpiringEvent.t() -> any()) | nil) :: t()
  def notify_login_expiring(%__MODULE__{login_expiring: {:pending, event}} = drain, callback) do
    LoginKeeper.invoke_callback(callback, event)
    %{drain | login_expiring: :notified}
  end

  def notify_login_expiring(%__MODULE__{} = drain, _callback), do: drain

  @spec stop_on_login_expiring?(t()) :: boolean()
  def stop_on_login_expiring?(%__MODULE__{login_expiring: value}), do: value != nil

  @spec accept(map()) :: t()
  def accept(%{reply_to: reply_to, reason: reason, timeout: timeout, sent_at: sent_at}) do
    # Another node's monotonic time says nothing here.
    sent_at = if node(reply_to) == node(), do: sent_at, else: now_ms()
    deadline = if timeout == :infinity, do: :infinity, else: sent_at + timeout
    %__MODULE__{reply_to: reply_to, reason: reason, deadline: deadline}
  end

  @spec remaining_ms(t()) :: timeout()
  def remaining_ms(%__MODULE__{deadline: :infinity}), do: :infinity
  def remaining_ms(%__MODULE__{deadline: deadline}), do: max(deadline - now_ms(), 0)

  @doc """
  Releases `jobs`. A Flow whose lease is gone belongs to someone else and is
  not counted; any other refusal is kept for the reply, and stops nothing.
  """
  @spec hand_back(t(), pid(), [map()]) :: t()
  def hand_back(%__MODULE__{} = drain, client, jobs) do
    jobs
    |> Enum.map(&lease/1)
    |> Enum.chunk_every(@max_items)
    |> Enum.reduce(drain, &release_batch(client, &1, &2))
  end

  defp release_batch(client, items, drain) do
    case WorkerBackpressure.retry(fn ->
           Flow.release_many(client, items, independent: true, reason: drain.reason)
         end) do
      answers when is_list(answers) -> Enum.reduce(answers, drain, &count/2)
      {:error, error} -> keep_error(drain, error)
    end
  end

  @spec keep_error(t(), term()) :: t()
  def keep_error(%__MODULE__{error: nil} = drain, error), do: %{drain | error: error}
  def keep_error(%__MODULE__{} = drain, _later), do: drain

  @spec reply(t()) :: :ok
  def reply(%__MODULE__{ended: ended}) when ended != nil do
    send(self(), ended)
    :ok
  end

  def reply(%__MODULE__{reply_to: nil}), do: :ok

  def reply(%__MODULE__{reply_to: reply_to} = drain) do
    result =
      if drain.error,
        do: {:error, drain.error},
        else: {:ok, %{released: drain.released, timed_out: drain.timed_out}}

    send(reply_to, {reply_to, result})
    :ok
  end

  @doc "A claimed job as `FerricStore.Flow.complete_many/3` takes it."
  @spec lease(map()) :: tuple()
  def lease(%{"id" => id, "lease_token" => lease, "fencing_token" => fencing} = job) do
    case Map.get(job, "partition_key") do
      partition when is_binary(partition) and partition != "" -> {id, partition, lease, fencing}
      _none -> {id, lease, fencing}
    end
  end

  defp send_and_wait(worker, timeout, reason) do
    ref = Process.monitor(worker, alias: :reply_demonitor)
    request = %{reply_to: ref, reason: reason, timeout: timeout, sent_at: now_ms()}
    send(worker, {:ferricstore_worker_drain, request})

    receive do
      {^ref, result} -> result
      {:DOWN, ^ref, :process, _worker, down} -> {:error, {:worker_down, down}}
    end
  end

  defp count("OK", drain), do: %{drain | released: drain.released + 1}

  defp count(["error", message], drain) when is_binary(message) do
    if LeaseKeeper.gone?(message),
      do: drain,
      else: keep_error(drain, %FerricStore.Error{message: message, status: :error, raw: message})
  end

  defp count(answer, drain), do: keep_error(drain, {:invalid_release_answer, answer})

  defp valid_timeout?(:infinity), do: true
  defp valid_timeout?(timeout), do: is_integer(timeout) and timeout in 0..@max_timeout

  defp valid_reason?(reason),
    do: is_binary(reason) and byte_size(reason) in 1..@max_reason_bytes

  defp now_ms, do: System.monotonic_time(:millisecond)
end
