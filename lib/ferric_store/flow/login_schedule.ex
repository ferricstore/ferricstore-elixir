defmodule FerricStore.Flow.LoginSchedule do
  @moduledoc false

  alias FerricStore.{ClientSession, TemporaryLoginRenewal, Types}
  alias FerricStore.Flow.LoginErrorPolicy

  @max_ttl_ms 604_800_000
  @min_delay_ms 100
  @skew_fallback_min_ms 1_000
  @skew_fallback_max_ms 10_000

  defstruct [
    :expires_at_ms,
    :max_expires_at_ms,
    :server_clock_offset_ms,
    :next_due_mono_ms,
    clock_precision: :none,
    failures: 0
  ]

  @type precision :: :none | :http_date | :exact
  @type t :: %__MODULE__{
          expires_at_ms: integer() | nil,
          max_expires_at_ms: integer() | nil,
          server_clock_offset_ms: integer() | nil,
          next_due_mono_ms: integer() | nil,
          clock_precision: precision(),
          failures: non_neg_integer()
        }

  @spec new() :: t()
  def new, do: %__MODULE__{}

  @spec on_renewal(
          t(),
          TemporaryLoginRenewal.t(),
          map(),
          ClientSession.reading(),
          integer(),
          integer(),
          (-> float())
        ) ::
          :disable
          | {:drain, :max_lifetime_reached, t()}
          | {:schedule, pos_integer(), t()}
  def on_renewal(
        _state,
        %TemporaryLoginRenewal{max_expires_at_ms: nil},
        _hint,
        _cc,
        _m,
        _w,
        _rng
      ),
      do: :disable

  def on_renewal(
        %__MODULE__{} = state,
        %TemporaryLoginRenewal{expires_at_ms: exp, max_expires_at_ms: max_ms},
        clock_hint,
        client_clock,
        mono_ms,
        wall_now_ms,
        rng
      ) do
    state = %{state | expires_at_ms: exp, max_expires_at_ms: max_ms, failures: 0}

    if exp >= max_ms do
      {:drain, :max_lifetime_reached, %{state | next_due_mono_ms: nil}}
    else
      {remaining_ms, state} =
        resolve_remaining(state, exp, max_ms, clock_hint, client_clock, mono_ms, wall_now_ms)

      delay_ms = compute_delay_ms(remaining_ms, max_ms - exp, rng)
      {:schedule, delay_ms, %{state | next_due_mono_ms: mono_ms + delay_ms}}
    end
  end

  @spec on_claim(t(), [map()], pos_integer() | nil, integer(), (-> float())) ::
          {:keep, t()} | {:reschedule, pos_integer(), t()}
  def on_claim(%__MODULE__{} = state, jobs, lease_ms, mono_ms, rng) when is_list(jobs) do
    case claim_server_now_ms(jobs, lease_ms) do
      nil ->
        {:keep, state}

      server_now_ms ->
        offset_ms = server_now_ms - mono_ms
        state = %{state | server_clock_offset_ms: offset_ms, clock_precision: :exact}
        maybe_reschedule_sooner(state, mono_ms, rng)
    end
  end

  defdelegate retry_backoff_ms(failures), to: LoginErrorPolicy
  defdelegate classify_error(reason, phase), to: LoginErrorPolicy, as: :classify
  defdelegate auth_error?(reason), to: LoginErrorPolicy

  defp resolve_remaining(state, exp, max_ms, clock_hint, client_clock, mono_ms, wall_now_ms) do
    case tier1_clock(exp, clock_hint, mono_ms) do
      {:ok, remaining_ms, offset_ms} ->
        {remaining_ms, %{state | server_clock_offset_ms: offset_ms, clock_precision: :exact}}

      :none ->
        state = merge_client_clock(state, client_clock)
        resolve_from_offset_or_wall(state, exp, max_ms, mono_ms, wall_now_ms)
    end
  end

  defp tier1_clock(exp, hint, mono_ms) when is_map(hint) do
    cond do
      is_integer(hint[:remaining_ms]) and hint[:remaining_ms] >= 0 ->
        rem_ms = hint[:remaining_ms]
        {:ok, rem_ms, exp - rem_ms - mono_ms}

      is_integer(hint[:server_now_ms]) ->
        server_now = hint[:server_now_ms]
        {:ok, max(0, exp - server_now), server_now - mono_ms}

      is_integer(hint[:ttl_ms]) and hint[:ttl_ms] >= 0 ->
        ttl_ms = hint[:ttl_ms]
        {:ok, ttl_ms, exp - ttl_ms - mono_ms}

      true ->
        :none
    end
  end

  defp tier1_clock(_exp, _hint, _mono_ms), do: :none

  defp merge_client_clock(state, {:exact, offset_ms}),
    do: %{state | server_clock_offset_ms: offset_ms, clock_precision: :exact}

  defp merge_client_clock(%{clock_precision: precision} = state, {:http_date, offset_ms})
       when precision != :exact,
       do: %{state | server_clock_offset_ms: offset_ms, clock_precision: :http_date}

  defp merge_client_clock(state, _other), do: state

  defp resolve_from_offset_or_wall(
         %{server_clock_offset_ms: offset_ms} = state,
         exp,
         _max_ms,
         mono_ms,
         _wall_now_ms
       )
       when is_integer(offset_ms) do
    {max(0, exp - (mono_ms + offset_ms)), state}
  end

  defp resolve_from_offset_or_wall(state, exp, max_ms, _mono_ms, wall_now_ms) do
    wall_rem = exp - wall_now_ms

    remaining_ms =
      if wall_rem > 0 and wall_rem <= @max_ttl_ms do
        wall_rem
      else
        min(@skew_fallback_max_ms, max(@skew_fallback_min_ms, max_ms - exp))
      end

    {remaining_ms, state}
  end

  defp maybe_reschedule_sooner(
         %{
           expires_at_ms: exp,
           max_expires_at_ms: max_ms,
           next_due_mono_ms: current_due,
           server_clock_offset_ms: offset_ms
         } = state,
         mono_ms,
         rng
       )
       when is_integer(exp) and is_integer(max_ms) and is_integer(current_due) and
              is_integer(offset_ms) do
    remaining_ms = max(0, exp - (mono_ms + offset_ms))
    delay_ms = compute_delay_ms(remaining_ms, max_ms - exp, rng)
    new_due = mono_ms + delay_ms

    if new_due < current_due,
      do: {:reschedule, delay_ms, %{state | next_due_mono_ms: new_due}},
      else: {:keep, state}
  end

  defp maybe_reschedule_sooner(state, _mono_ms, _rng), do: {:keep, state}

  defp compute_delay_ms(remaining_ms, headroom_ms, rng) do
    factor = 0.40 + rng.() * 0.20
    jittered = round(max(remaining_ms, 0) * factor)

    if is_integer(headroom_ms) and headroom_ms > 0 and headroom_ms < jittered do
      max(@min_delay_ms, min(jittered, headroom_ms))
    else
      max(@min_delay_ms, jittered)
    end
  end

  defp claim_server_now_ms(jobs, lease_ms) do
    Enum.find_value(jobs, fn
      job when is_map(job) -> extract_job_server_now(job, lease_ms)
      _other -> nil
    end)
  end

  defp extract_job_server_now(job, lease_ms) do
    expires = Types.get(job, "lease_expires_at_ms") || Types.get(job, "lease_deadline_ms")
    updated = Types.get(job, "updated_at_ms")

    cond do
      is_integer(expires) and is_integer(lease_ms) and lease_ms > 0 -> expires - lease_ms
      is_integer(updated) and updated > 0 -> updated
      true -> nil
    end
  end
end
