defmodule FerricStore.Flow.PushOptions do
  @moduledoc false

  alias FerricStore.Codec.Raw
  alias FerricStore.{DeadlineBudget, Result}
  alias FerricStore.Flow.{ClaimPreference, ClaimResponseDecoder, Payload, PushSubscription}

  @default_timeout 5_000
  @status_atoms %{
    1 => :error,
    2 => :auth,
    3 => :noperm,
    4 => :busy,
    5 => :reroute,
    6 => :bad_request
  }

  @spec build_claim_payload(binary(), keyword()) :: {:ok, map()} | {:error, term()}
  def build_claim_payload(type, opts) do
    with :ok <- validate_worker(Keyword.get(opts, :worker)),
         :ok <- ClaimPreference.validate(opts) do
      claim_opts =
        opts
        |> Keyword.take([
          :worker,
          :lease_ms,
          :state,
          :partition_key,
          :partition_keys,
          :priority,
          :reclaim_expired,
          :reclaim_ratio,
          :include_state,
          :include_attributes
          | ClaimPreference.options()
        ])
        |> Keyword.put_new(:include_attributes, false)
        |> Keyword.put(:limit, Keyword.get(opts, :max_batch, 16))
        |> Keyword.put(:block_ms, -1)

      {:ok, Payload.claim_due_payload(type, claim_opts)}
    end
  end

  defp validate_worker(worker) when is_binary(worker) and worker != "", do: :ok
  defp validate_worker(worker), do: {:error, {:invalid_flow_option, :worker, worker}}

  @default_max_draining 16
  @max_draining_limit 48

  @spec subscription_params(keyword()) ::
          {:ok, pos_integer(), non_neg_integer(), pos_integer()} | {:error, term()}
  def subscription_params(opts) do
    sub_id = Keyword.get(opts, :subscription_id, 1)
    initial_credits = Keyword.get(opts, :initial_credits, 64)
    max_batch = Keyword.get(opts, :max_batch, 16)

    if is_integer(sub_id) and sub_id > 0 and is_integer(initial_credits) and
         initial_credits >= 0 and is_integer(max_batch) and max_batch > 0 do
      {:ok, sub_id, initial_credits, max_batch}
    else
      {:error, {:invalid_push_subscription_params, {sub_id, initial_credits, max_batch}}}
    end
  end

  @spec max_draining(keyword()) :: {:ok, pos_integer()} | {:error, term()}
  def max_draining(opts) do
    value = Keyword.get(opts, :max_draining_subscriptions, @default_max_draining)

    if is_integer(value) and value in 1..@max_draining_limit,
      do: {:ok, value},
      else: {:error, {:invalid_option, :max_draining_subscriptions, value}}
  end

  @spec decode_rows(list(), module()) :: list() | {:error, FerricStore.Error.t()}
  def decode_rows(rows, Raw),
    do: ClaimResponseDecoder.decode_raw(rows, DeadlineBudget.new(:infinity))

  def decode_rows(rows, codec), do: ClaimResponseDecoder.decode(rows, codec)

  @spec termination_error(non_neg_integer(), binary()) :: FerricStore.Error.t()
  def termination_error(status, message) do
    {:error, error} = Result.error({Map.get(@status_atoms, status, :error), message})
    error
  end

  @spec call_timeout(timeout()) :: timeout()
  def call_timeout(:infinity), do: :infinity
  def call_timeout(timeout) when is_integer(timeout) and timeout >= 0, do: timeout + 5_000
  def call_timeout(_other), do: @default_timeout + 5_000

  @spec stream(pid(), keyword()) :: Enumerable.t()
  def stream(subscription, opts \\ []) when is_pid(subscription) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, :infinity)
    auto_credits? = Keyword.get(opts, :auto_credits, false)

    Stream.resource(
      fn -> subscription end,
      fn sub -> next_stream_batch(sub, timeout, auto_credits?) end,
      fn _sub -> :ok end
    )
  end

  defp next_stream_batch(sub, timeout, auto_credits?) do
    case PushSubscription.recv(sub, timeout) do
      {:ok, jobs} ->
        if auto_credits? and jobs != [] do
          _ = PushSubscription.grant_credits(sub, length(jobs), no_reply: true)
        end

        {[jobs], sub}

      {:error, :closed} ->
        {:halt, sub}

      {:error, :timeout} ->
        {:halt, sub}

      {:error, %FerricStore.Error{} = error} ->
        raise error

      {:error, reason} ->
        raise FerricStore.Error, message: inspect(reason), raw: reason
    end
  end
end
