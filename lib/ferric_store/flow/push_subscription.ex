defmodule FerricStore.Flow.PushSubscription do
  @moduledoc """
  Receives Flows that the server sends as they become due, in place of asking for them.

  Use it for a worker that must start the moment work comes in. `FerricStore.Queue.Worker`
  with `mode: :push` does the whole loop for you; use this module for a loop of your own.

      alias FerricStore.Flow.PushSubscription

      {:ok, subscription} =
        FerricStore.Flow.open_push_subscription(url, "thumbnail", worker: "w1", max_batch: 16)

      {:ok, jobs} = PushSubscription.recv(subscription)

      FerricStore.Flow.complete_many(client, jobs)

      # Ready for as many again.
      :ok = PushSubscription.grant_credits(subscription, length(jobs))

      :ok = PushSubscription.close(subscription)

  Pushed jobs are leased, like claimed ones: finish them with the functions of
  `FerricStore.Flow` before the lease ends. They come without payloads; read those with
  `FerricStore.Flow.get/3`.

  ## Credits

  A credit is room for one job. The server sends jobs until the credits are used up, and
  then waits. So give back as many as you finished. A worker that gives none back gets no
  more work, which is how it keeps from being flooded.

  ## Closing

  A subscription has a connection of its own, and ends with the process that opened it. Jobs
  that were sent and that nobody received then wait for their lease to end. So call `drain/2`
  first, which returns them, and hand them back with `FerricStore.Flow.release_many/3`; or
  `close/2` when you have them all.

  Works over the native protocol only, `ferric://` and `ferrics://`, with a server that can
  push; otherwise opening it returns `{:error, :flow_push_unsupported}`.

  ## Fields

  The struct is the state of the process, and is only of use in a debugger: `:conn` and
  `:conn_ref` are its connection, `:subscription_id`, `:next_subscription_id`, `:type`,
  `:initial_credits`, `:max_batch`, and `:codec` its options and monotonic subscription id
  allocator, `:active_credits` the remaining credits tracked on the active subscription,
  `:draining` a map of superseded subscription ids to their remaining credits still draining
  before unsubscribe, `:unsubscribing` in-flight async unsubscribes awaiting confirmation,
  `:max_draining` the cap on concurrent draining subscriptions, `:pending_resubscribe` a
  deferred preference switch waiting for a draining slot or zero active credits,
  `:deferred_resubscribe_warned` whether a consecutive deferred resubscribe failure streak has
  already been logged, `:queue` the jobs that nobody received yet, `:waiters` the callers of
  `recv/2`, `:closed` and `:terminal_error` whether and why it ended.
  """

  use GenServer

  alias FerricStore.Codec.Raw

  alias FerricStore.Flow.{
    ArgumentValidator,
    PushConnection,
    PushDelivery,
    PushOptions,
    PushResubscribe
  }

  alias FerricStore.Protocol.FlowPushCodec
  alias FerricStore.SDK.Native.Connection

  @default_timeout 5_000
  @push_batch_opcode FlowPushCodec.batch_opcode()

  defstruct [
    :conn,
    :conn_ref,
    :subscription_id,
    :next_subscription_id,
    :type,
    :initial_credits,
    :max_batch,
    :codec,
    active_credits: 0,
    draining: %{},
    unsubscribing: %{},
    max_draining: 16,
    pending_resubscribe: nil,
    deferred_resubscribe_warned: false,
    queue: :queue.new(),
    waiters: [],
    closed: false,
    terminal_error: nil
  ]

  @doc """
  Opens a subscription, linked to the calling process.
  `FerricStore.Flow.open_push_subscription/3` is the same.

  `target` is a URL, or the options of `FerricStore.start_link/1` as a keyword list or map; not
  a client. `type` is the type of the Flows.

  ## Options

    * `:worker` - your name. It is shown as the owner of the jobs. Required.
    * `:initial_credits` - how many jobs the server may send before you give credits, up to
      100,000, `64` unless given.
    * `:max_batch` - how many jobs come at most in one batch, up to 10,000, `16` unless
      given.
    * `:lease_ms` - how long you hold a job, `30_000` unless given. It starts when the
      server sends the job, so count the time that it waits here too.
    * `:state`, `:partition_key`, `:partition_keys`, `:priority`, `:reclaim_expired`,
      `:reclaim_ratio`, `:prefer_partitions`, `:prefer_states`, `:prefer_window_ms` -
      which Flows, as in `FerricStore.Flow.claim_due/3`.
    * `:include_state` - `true` adds `"run_state"` to each job.
    * `:include_attributes` - `true` adds `"attributes"`.
    * `:codec` - for the attributes and values of the jobs, `FerricStore.Codec.Raw` unless
      given.
    * `:subscription_id` - a number for this subscription on its connection, `1` unless
      given; leave it out.
    * `:max_draining_subscriptions` - maximum superseded subscriptions kept open while
      draining remaining credits after `resubscribe/3`, `1..48`, `16` unless given.
    * `:timeout` - milliseconds for connecting and subscribing, `5_000` unless given.

  Returns `{:ok, subscription}`, or `{:error, reason}`:

    * `:flow_push_unsupported` - this server cannot push. Claim with `:block_ms` instead.
    * `:claim_preference_unsupported` - the server does not support `:prefer_partitions`.
    * `{:claim_state_preference_unsupported, message}` - the server does not support
      `:prefer_states` (requires `ferricstore2` `v0.2.18` or newer).
    * `{:invalid_url_scheme, scheme}` - HTTP cannot push.
    * `{:invalid_push_subscription_params, values}` - `:subscription_id`,
      `:initial_credits` or `:max_batch` is not a number that fits.

  ## Examples

      {:ok, subscription} =
        FerricStore.Flow.PushSubscription.start_link(url, "thumbnail",
          worker: "w1",
          lease_ms: 60_000,
          initial_credits: 32
        )
  """
  @spec start_link(binary() | keyword() | map(), binary(), keyword()) :: GenServer.on_start()
  def start_link(target, type, opts \\ []) when is_list(opts),
    do: GenServer.start_link(__MODULE__, {target, type, opts})

  @doc """
  Waits for the next batch of jobs.

  Waits up to `timeout` milliseconds, `5_000` unless given, or `:infinity`. `0` looks only
  at what is there already.

  Returns `{:ok, jobs}`, a list of maps with `"id"`, `"partition_key"`, `"lease_token"` and
  `"fencing_token"`; `{:error, :timeout}` when nothing came; and `{:error, :closed}` or
  another reason when the subscription ended.

  ## Examples

      case FerricStore.Flow.PushSubscription.recv(subscription, 1_000) do
        {:ok, jobs} -> Enum.map(jobs, & &1["id"])
        {:error, :timeout} -> :nothing_yet
      end
  """
  @spec recv(pid(), timeout()) :: {:ok, [map()]} | {:error, term()}
  def recv(subscription, timeout \\ @default_timeout) when is_pid(subscription) do
    GenServer.call(subscription, {:recv, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> {:error, :closed}
  end

  @doc """
  Tells the server that it may send `credits` more jobs.

  Give as many as you finished; see [Credits](#module-credits).

  ## Options

    * `:no_reply` - `true`, the default, does not wait for an answer of the server. `false`
      waits, to be sure that it took them.
    * `:timeout` - milliseconds to wait, `5_000` unless given.

  Returns `:ok`, or `{:error, reason}`; `:closed` when the subscription ended.

  ## Examples

      :ok = FerricStore.Flow.PushSubscription.grant_credits(subscription, 16)
  """
  @spec grant_credits(pid(), non_neg_integer(), keyword()) :: :ok | {:error, term()}
  def grant_credits(subscription, credits, opts \\ [])
      when is_pid(subscription) and is_list(opts) do
    no_reply = Keyword.get(opts, :no_reply, true)
    timeout = Keyword.get(opts, :timeout, @default_timeout)
    call_timeout = PushOptions.call_timeout(timeout)
    GenServer.call(subscription, {:grant_credits, credits, no_reply, timeout}, call_timeout)
  catch
    :exit, _reason -> {:error, :closed}
  end

  @doc """
  Replaces the active subscription with new claim options (for example updated
  `:prefer_partitions` or `:prefer_states`).

  The replacement subscription opens with `0` initial credits and receives all subsequent
  `grant_credits/3` calls, so total leased Flows never exceed the subscription's credit
  budget. Any previous subscription that still holds remaining credits stays open until
  those credits are consumed and is only unsubscribed once its remaining credits reach `0`
  (or immediately if it already held `0` credits).

  Preferences are advisory: until the previous subscription's remaining credits are
  consumed, up to that many Flows may still arrive under the previous preference. Keeping
  the previous subscription open while its credits drain prevents dropping or leaking
  leased Flows. If the draining cap (`:max_draining_subscriptions`) is reached while the
  active subscription still holds credits, the switch is deferred and applied automatically
  as soon as a draining slot frees up or active credits reach `0`.

  ## Examples

      :ok =
        FerricStore.Flow.PushSubscription.resubscribe(subscription,
          worker: "w1",
          partition_key: :any,
          prefer_partitions: ["model-b"]
        )
  """
  @spec resubscribe(pid(), keyword(), keyword()) :: :ok | {:error, term()}
  def resubscribe(subscription, claim_opts, opts \\ [])
      when is_pid(subscription) and is_list(claim_opts) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    GenServer.call(
      subscription,
      {:resubscribe, claim_opts, timeout},
      PushOptions.call_timeout(timeout)
    )
  catch
    :exit, _reason -> {:error, :closed}
  end

  @doc """
  Ends the subscription and its connection.

  Jobs that were sent and not finished stay leased until their lease ends. Use `drain/2` to
  get those that you have not received. Waits up to `timeout` milliseconds, `5_000` unless
  given. Always returns `:ok`, also when it was closed before.

  ## Examples

      :ok = FerricStore.Flow.PushSubscription.close(subscription)
  """
  @spec close(pid(), timeout()) :: :ok
  def close(subscription, timeout \\ @default_timeout) when is_pid(subscription) do
    GenServer.call(subscription, {:close, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> :ok
  end

  @doc """
  Ends the subscription, and returns the jobs that were sent but never received.

  Hand them to `FerricStore.Flow.release_many/3`, so that another worker has them at once and
  does not have to wait for their lease. Waits up to `timeout` milliseconds, `5_000` unless
  given. Returns `[]` when there are none, or when the subscription is closed.

  ## Examples

      jobs = FerricStore.Flow.PushSubscription.drain(subscription)
      FerricStore.Flow.release_many(client, jobs, reason: "shutting down")
  """
  @spec drain(pid(), timeout()) :: [map()]
  def drain(subscription, timeout \\ @default_timeout) when is_pid(subscription) do
    GenServer.call(subscription, {:drain, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> []
  end

  @doc """
  Makes a stream of batches out of a subscription, to work on with `Enum` and `Stream`.

  Each element is a list of jobs. The stream ends when the subscription is closed or
  `:timeout` ran out, and raises a `FerricStore.Error` when the server ended it. It does not
  close the subscription.

  ## Options

    * `:timeout` - how long to wait for each batch, in milliseconds. `:infinity` unless
      given.
    * `:auto_credits` - `true` gives back as many credits as jobs came, *before* you work on
      them. `false` unless given: call `grant_credits/3` yourself after the work, else the
      server stops when the credits are used up.

  ## Examples

      subscription
      |> FerricStore.Flow.PushSubscription.stream(timeout: 1_000)
      |> Enum.each(fn jobs ->
        FerricStore.Flow.complete_many(client, jobs)
        FerricStore.Flow.PushSubscription.grant_credits(subscription, length(jobs))
      end)
  """
  @spec stream(pid(), keyword()) :: Enumerable.t()
  defdelegate stream(subscription, opts \\ []), to: PushOptions

  @impl true
  def init({target, type, opts}) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    with :ok <- ArgumentValidator.validate(:open_push_subscription, :type, type),
         {:ok, claim} <- PushOptions.build_claim_payload(type, opts),
         {:ok, sub_id, credits, max_batch} <- PushOptions.subscription_params(opts),
         {:ok, max_draining} <- PushOptions.max_draining(opts),
         {:ok, conn, _endpoint} <- PushConnection.open(target, self(), opts) do
      case subscribe(conn, sub_id, credits, max_batch, claim, timeout) do
        :ok ->
          {:ok,
           %__MODULE__{
             conn: conn,
             conn_ref: Process.monitor(conn),
             subscription_id: sub_id,
             next_subscription_id: sub_id + 1,
             type: type,
             initial_credits: credits,
             active_credits: credits,
             max_batch: max_batch,
             max_draining: max_draining,
             codec: Keyword.get(opts, :codec, Raw)
           }}

        # `{:error, _}`, unlike `{:stop, _}`, ends this process normally, so a
        # failed start returns the error instead of killing the linked caller.
        {:error, reason} ->
          Connection.close(conn)
          {:error, reason}
      end
    end
  end

  defp subscribe(conn, sub_id, credits, max_batch, claim, timeout) do
    if Map.get(Connection.compact_response_codecs(conn, timeout), @push_batch_opcode) ==
         "flow_push_batch_v1",
       do: PushConnection.subscribe(conn, sub_id, credits, max_batch, claim, timeout),
       else: {:error, :flow_push_unsupported}
  end

  @impl true
  def handle_call({:recv, timeout}, from, state) do
    case :queue.out(state.queue) do
      {{:value, batch}, queue} ->
        {:reply, {:ok, batch}, %{state | queue: queue}}

      {:empty, _queue} when state.closed ->
        {:reply, {:error, state.terminal_error || :closed}, state}

      {:empty, _queue} when timeout == 0 ->
        {:reply, {:error, :timeout}, state}

      {:empty, _queue} ->
        {:noreply, PushDelivery.wait(state, from, timeout)}
    end
  end

  def handle_call(
        {:grant_credits, _credits, _no_reply, _timeout},
        _from,
        %{closed: true} = state
      ),
      do: {:reply, {:error, state.terminal_error || :closed}, state}

  def handle_call({:grant_credits, credits, no_reply, timeout}, _from, state),
    do: PushResubscribe.grant_credits(state, credits, no_reply, timeout)

  def handle_call({:resubscribe, _claim_opts, _timeout}, _from, %{closed: true} = state),
    do: {:reply, {:error, state.terminal_error || :closed}, state}

  def handle_call({:resubscribe, claim_opts, timeout}, _from, state),
    do: PushResubscribe.resubscribe(state, claim_opts, timeout)

  def handle_call(
        {:resubscribe_worker, _claim_opts, _timeout, _worker, _tag},
        _from,
        %{closed: true} = state
      ),
      do: {:reply, {:error, state.terminal_error || :closed}, state}

  def handle_call({:resubscribe_worker, claim_opts, timeout, worker, tag}, _from, state),
    do: PushResubscribe.resubscribe(state, claim_opts, timeout, {worker, tag})

  def handle_call({:close, timeout}, _from, state),
    do: {:stop, :normal, :ok, shutdown_connection(state, timeout)}

  def handle_call({:drain, timeout}, _from, state) do
    ended = shutdown_connection(state, timeout)
    {:stop, :normal, PushDelivery.undelivered(ended, state.conn), ended}
  end

  @impl true
  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode, {:jobs, sub_id, rows}},
        %{conn: conn} = state
      ),
      do: {:noreply, PushDelivery.deliver_frame(state, sub_id, rows)}

  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode,
         {:terminated, sub_id, status, message}},
        %{conn: conn, subscription_id: sub_id} = state
      ) do
    {:noreply, PushDelivery.fail(state, PushOptions.termination_error(status, message))}
  end

  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode,
         {:terminated, sub_id, _status, _message}},
        %{conn: conn} = state
      ) do
    {:noreply, PushResubscribe.handle_draining_terminated(state, sub_id)}
  end

  def handle_info({:ferricstore_connection_response, conn, tag, _result}, %{conn: conn} = state),
    do: {:noreply, PushResubscribe.unsubscribe_completed(state, tag)}

  def handle_info(:apply_pending_resubscribe, state),
    do: {:noreply, PushResubscribe.apply_pending(state)}

  def handle_info({:recv_timeout, token}, state),
    do: {:noreply, PushDelivery.expire(state, token)}

  def handle_info({:DOWN, ref, :process, conn, reason}, %{conn: conn, conn_ref: ref} = state),
    do: {:noreply, PushDelivery.fail(state, state.terminal_error || {:connection_closed, reason})}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state), do: PushConnection.teardown(state, 1_000)

  defp shutdown_connection(%{closed: true, conn: nil} = state, _timeout), do: state

  defp shutdown_connection(state, timeout) do
    PushConnection.teardown(state, timeout)
    PushDelivery.fail(%{state | conn: nil, conn_ref: nil}, :closed)
  end
end
