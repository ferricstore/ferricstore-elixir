defmodule FerricStore.Flow.LoginKeeper do
  @moduledoc """
  Automatically renews a worker's self-renewing temporary login in the background and
  notifies the worker to drain cleanly when the login reaches its maximum lifetime or is
  revoked.

  `FerricStore.Queue.Worker` and `FerricStore.Workflow.Worker` start and manage a
  `LoginKeeper` automatically with zero configuration. When the client has no configured
  username or uses `"default"`, starting a keeper returns `:ignore` and sends zero
  commands.

      {:ok, keeper} = FerricStore.Flow.LoginKeeper.start_link(client: client, worker: self())
      :ok = FerricStore.Flow.LoginKeeper.stop(keeper)

  ## How self-renewal works

    1. Sends one initial probe `ACL RENEW <username> TTL 604800`.
    2. If the login has no `max_expires_at_ms` ceiling or the server permanently refuses
       (`NOPERM`, `ERR no temporary login`, `ERR unknown subcommand`, or format-level
       errors), the keeper stops silently with zero retries.
    3. Otherwise it schedules the next renewal at `40%..60%` of the remaining server-clock
       lifetime (clamped to remaining headroom before `max_expires_at_ms`), using a
       4-tier clock-skew-safe hierarchy anchored to the monotonic clock (Tier 1: server
       hints in `ACL RENEW` / `STARTUP`; Tier 2: HTTP `Date` headers with a 1s margin and
       Flow claim lease timestamps; Tier 3: anchored monotonic offset; Tier 4: bounded
       wall-clock fallback with skew protection).
    4. When `expires_at_ms >= max_expires_at_ms` (pure server-clock comparison) or an
       active login is revoked/expired (`WRONGPASS`, `NOAUTH`, `ERR no temporary login`,
       `NOPERM`), the keeper sends `{:ferricstore_login_expiring, %FerricStore.LoginExpiringEvent{}}`
       to the worker and stops cleanly.
  """

  use GenServer

  require Logger

  alias FerricStore.ACL.TemporaryLogins
  alias FerricStore.{ClientSession, FailureFormatter, LoginExpiringEvent}
  alias FerricStore.Flow.LoginSchedule

  @renew_ttl_seconds 604_800
  @default_timeout 5_000

  @doc """
  Starts a `LoginKeeper` linked to the calling process.

  Returns `:ignore` when the client has no configured username or uses `"default"`.

  ## Options

    * `:client` - the `FerricStore` client pid. Required.
    * `:worker` - the worker pid that receives `{:ferricstore_login_expiring, event}`.
      Defaults to `self()`.
    * `:timeout` - request timeout in milliseconds for each `ACL RENEW` call, `5_000`
      unless given.

  ## Examples

      case FerricStore.Flow.LoginKeeper.start_link(client: client, worker: self()) do
        {:ok, keeper} -> FerricStore.Flow.LoginKeeper.stop(keeper)
        :ignore -> :ok
      end
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts) do
    client = Keyword.fetch!(opts, :client)

    case ClientSession.username(client) do
      user when user in [nil, "", "default"] ->
        :ignore

      username ->
        worker = Keyword.get(opts, :worker, self())
        GenServer.start_link(__MODULE__, {client, username, worker, opts})
    end
  end

  @doc """
  Starts a `LoginKeeper` when the client uses a non-default username, returning
  `{:ok, pid}` or `{:ok, nil}` when self-renewal does not apply.

  ## Examples

      {:ok, keeper} = FerricStore.Flow.LoginKeeper.maybe_start_link(client, self())
      :ok = FerricStore.Flow.LoginKeeper.stop(keeper)
  """
  @spec maybe_start_link(pid(), pid(), keyword()) :: {:ok, pid() | nil} | {:error, term()}
  def maybe_start_link(client, worker \\ self(), opts \\ [])
      when is_pid(client) and is_pid(worker) and is_list(opts) do
    case start_link(Keyword.merge([client: client, worker: worker], opts)) do
      {:ok, pid} -> {:ok, pid}
      :ignore -> {:ok, nil}
      {:error, _reason} = error -> error
    end
  end

  @doc """
  Feeds claimed Flow jobs to the keeper so it can calibrate its exact server clock offset
  and reschedule an earlier renewal if needed.

  A no-op when `keeper` is `nil` or `jobs` is empty.

  ## Examples

      :ok = FerricStore.Flow.LoginKeeper.observe_claim(nil, [], 30_000)
  """
  @spec observe_claim(pid() | nil, [map()], pos_integer() | nil) :: :ok
  def observe_claim(nil, _jobs, _lease_ms), do: :ok
  def observe_claim(_keeper, [], _lease_ms), do: :ok

  def observe_claim(keeper, jobs, lease_ms) when is_pid(keeper) and is_list(jobs) do
    send(keeper, {:claim_observed, jobs, lease_ms, System.monotonic_time(:millisecond)})
    :ok
  end

  @doc """
  Notifies the keeper that a worker request encountered an authentication error so it can
  verify login status immediately rather than waiting for the next scheduled timer.

  A no-op when `keeper` is `nil`.

  ## Examples

      :ok = FerricStore.Flow.LoginKeeper.notify_auth_error(nil)
  """
  @spec notify_auth_error(pid() | nil) :: :ok
  def notify_auth_error(nil), do: :ok

  def notify_auth_error(keeper) when is_pid(keeper) do
    send(keeper, :auth_error_observed)
    :ok
  end

  @doc """
  Stops a running `LoginKeeper` cleanly and cancels its timer. Safe to call with `nil` or
  an already stopped pid.

  ## Examples

      :ok = FerricStore.Flow.LoginKeeper.stop(nil)
  """
  @spec stop(pid() | nil) :: :ok
  def stop(nil), do: :ok

  def stop(keeper) when is_pid(keeper) do
    GenServer.stop(keeper, :normal, 1_000)
  catch
    :exit, _reason -> :ok
  end

  @doc false
  @spec invoke_callback((LoginExpiringEvent.t() -> any()) | nil, LoginExpiringEvent.t()) :: :ok
  def invoke_callback(nil, _event), do: :ok

  def invoke_callback(fun, %LoginExpiringEvent{} = event) when is_function(fun, 1) do
    _ = fun.(event)
    :ok
  rescue
    error ->
      Logger.warning(
        "ferricstore: on_login_expiring callback raised for #{inspect(event.username)}: " <>
          FailureFormatter.exception_message(error, "error")
      )

      :ok
  catch
    kind, reason ->
      Logger.warning(
        "ferricstore: on_login_expiring callback #{kind} for #{inspect(event.username)}: " <>
          FailureFormatter.inspect_term(reason)
      )

      :ok
  end

  @impl true
  def init({client, username, worker, opts}) do
    state = %{
      client: client,
      username: username,
      worker: worker,
      worker_ref: Process.monitor(worker),
      phase: :probing,
      schedule: LoginSchedule.new(),
      timer: nil,
      timeout: Keyword.get(opts, :timeout, @default_timeout),
      rng: Keyword.get(opts, :rng, &:rand.uniform/0),
      backoff_fun: Keyword.get(opts, :backoff_fun, &LoginSchedule.retry_backoff_ms/1)
    }

    send(self(), :renew)
    {:ok, state}
  end

  @impl true
  def handle_info(:renew, state) do
    state = cancel_timer(state)
    run_renewal(state)
  end

  def handle_info({:claim_observed, jobs, lease_ms, mono_ms}, state) do
    case LoginSchedule.on_claim(state.schedule, jobs, lease_ms, mono_ms, state.rng) do
      {:keep, schedule} ->
        {:noreply, %{state | schedule: schedule}}

      {:reschedule, delay_ms, schedule} ->
        {:noreply, %{state | schedule: schedule} |> schedule_timer(delay_ms)}
    end
  end

  def handle_info(:auth_error_observed, %{phase: :active} = state) do
    state = cancel_timer(state)
    run_renewal(state)
  end

  def handle_info(:auth_error_observed, state), do: {:noreply, state}

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{worker_ref: ref} = state) do
    {:stop, :normal, cancel_timer(state)}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    _ = cancel_timer(state)
    :ok
  end

  defp run_renewal(state) do
    case TemporaryLogins.renew_with_clock(
           state.client,
           state.username,
           @renew_ttl_seconds,
           timeout: state.timeout
         ) do
      {:ok, renewal, clock_hint} ->
        handle_renewal_ok(state, renewal, clock_hint)

      {:error, reason} ->
        handle_renewal_error(state, reason)
    end
  end

  defp handle_renewal_ok(state, renewal, clock_hint) do
    mono_ms = System.monotonic_time(:millisecond)
    wall_now_ms = System.system_time(:millisecond)
    client_clock = ClientSession.server_clock(state.client)

    case LoginSchedule.on_renewal(
           state.schedule,
           renewal,
           clock_hint,
           client_clock,
           mono_ms,
           wall_now_ms,
           state.rng
         ) do
      :disable ->
        {:stop, :normal, state}

      {:drain, reason, schedule} ->
        notify_expiring(state, schedule, reason)
        {:stop, :normal, %{state | phase: :active, schedule: schedule}}

      {:schedule, delay_ms, schedule} ->
        {:noreply, %{state | phase: :active, schedule: schedule} |> schedule_timer(delay_ms)}
    end
  end

  defp handle_renewal_error(state, reason) do
    case LoginSchedule.classify_error(reason, state.phase) do
      :disable ->
        {:stop, :normal, state}

      :client_closed ->
        {:stop, :normal, state}

      :revoked_or_expired ->
        notify_expiring(state, state.schedule, :revoked_or_expired)
        {:stop, :normal, state}

      :transient ->
        failures = state.schedule.failures + 1
        delay_ms = state.backoff_fun.(failures)
        schedule = %{state.schedule | failures: failures, next_due_mono_ms: nil}
        {:noreply, %{state | schedule: schedule} |> schedule_timer(delay_ms)}
    end
  end

  defp notify_expiring(state, schedule, reason) do
    event = %LoginExpiringEvent{
      username: state.username,
      expires_at_ms: schedule.expires_at_ms,
      max_expires_at_ms: schedule.max_expires_at_ms,
      reason: reason
    }

    send(state.worker, {:ferricstore_login_expiring, event})
  end

  defp schedule_timer(state, delay_ms) do
    state = cancel_timer(state)
    %{state | timer: Process.send_after(self(), :renew, delay_ms)}
  end

  defp cancel_timer(%{timer: nil} = state), do: state

  defp cancel_timer(%{timer: ref} = state) do
    _ = Process.cancel_timer(ref)

    receive do
      :renew -> :ok
    after
      0 -> :ok
    end

    %{state | timer: nil}
  end
end
