defmodule FerricStore.Flow.PoolKeeperConfig do
  @moduledoc false

  alias FerricStore.BoundedListValidator

  @default_ttl_ms 30_000
  @default_timeout 5_000
  @default_leave_timeout 1_000
  @max_name_bytes 256
  @max_partitions 1_024
  @allowed_keys [:pool, :partition_keys, :ttl_ms, :worker, :timeout, :leave_timeout]

  @spec parse(pid(), pid(), binary(), keyword(), term()) :: {:ok, map()} | {:error, term()}
  def parse(client, worker_pid, default_worker, claim_opts, pool_opts) do
    with :ok <- reject_prefer_partitions_conflict(claim_opts),
         :ok <- validate_keyword(pool_opts) do
      validate(client, worker_pid, default_worker, claim_opts, pool_opts)
    end
  end

  defp reject_prefer_partitions_conflict(claim_opts) do
    if Keyword.has_key?(claim_opts, :prefer_partitions),
      do: {:error, {:conflicting_option, :worker_pool, :prefer_partitions}},
      else: :ok
  end

  defp validate_keyword(opts) when is_list(opts) do
    if Keyword.keyword?(opts),
      do: :ok,
      else: {:error, {:invalid_option, :worker_pool, opts}}
  end

  defp validate_keyword(opts), do: {:error, {:invalid_option, :worker_pool, opts}}

  defp validate(client, worker_pid, default_worker, claim_opts, opts) do
    worker = resolve_worker_name(opts, default_worker)

    with :ok <- check_supported_keys(opts),
         {:ok, pool} <- check_name(:invalid_pool, Keyword.get(opts, :pool)),
         {:ok, worker} <- check_name(:invalid_worker, worker),
         {:ok, partition_keys} <- check_partitions(Keyword.get(opts, :partition_keys)),
         {:ok, ttl_ms} <- check_ttl(Keyword.get(opts, :ttl_ms, @default_ttl_ms)),
         {:ok, timeout} <- check_timeout(Keyword.get(opts, :timeout, @default_timeout)),
         {:ok, leave_timeout} <-
           check_timeout(Keyword.get(opts, :leave_timeout, @default_leave_timeout)) do
      {:ok,
       %{
         client: client,
         worker_pid: worker_pid,
         pool: pool,
         worker: worker,
         partition_keys: partition_keys,
         ttl_ms: ttl_ms,
         timeout: timeout,
         leave_timeout: leave_timeout,
         dynamic_states?: is_function(Keyword.get(claim_opts, :prefer_states), 0)
       }}
    end
  end

  defp check_supported_keys(opts) do
    case opts |> Keyword.keys() |> Enum.reject(&(&1 in @allowed_keys)) |> Enum.uniq() do
      [] -> :ok
      unsupported -> {:error, {:invalid_option, :worker_pool, {:unsupported_keys, unsupported}}}
    end
  end

  defp check_name(tag, value) do
    if valid_name?(value),
      do: {:ok, value},
      else: {:error, {:invalid_option, :worker_pool, {tag, value}}}
  end

  defp check_partitions(value) do
    if valid_partitions?(value),
      do: {:ok, value},
      else: {:error, {:invalid_option, :worker_pool, {:invalid_partition_keys, value}}}
  end

  defp check_ttl(ttl_ms) when is_integer(ttl_ms) and ttl_ms in 1_000..600_000, do: {:ok, ttl_ms}
  defp check_ttl(ttl_ms), do: {:error, {:invalid_option, :worker_pool, {:invalid_ttl_ms, ttl_ms}}}

  defp check_timeout(timeout) do
    if valid_timeout?(timeout),
      do: {:ok, timeout},
      else: {:error, {:invalid_option, :worker_pool, :invalid_timeout}}
  end

  defp resolve_worker_name(opts, default_worker) do
    case Keyword.fetch(opts, :worker) do
      {:ok, nil} -> unique_worker_name(default_worker)
      {:ok, explicit} -> explicit
      :error -> unique_worker_name(default_worker)
    end
  end

  @doc false
  @spec unique_worker_name(term()) :: binary()
  def unique_worker_name(base) do
    suffix = ":" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    prefix = if is_binary(base) and base != "", do: base, else: "elixir-worker"
    max_prefix = @max_name_bytes - byte_size(suffix)

    truncated =
      case truncate_utf8(prefix, max_prefix) do
        "" -> "elixir-worker"
        value -> value
      end

    truncated <> suffix
  end

  defp truncate_utf8(binary, max_bytes) when byte_size(binary) <= max_bytes do
    if String.valid?(binary), do: binary, else: do_truncate_utf8(binary, max_bytes, <<>>)
  end

  defp truncate_utf8(binary, max_bytes), do: do_truncate_utf8(binary, max_bytes, <<>>)

  defp do_truncate_utf8(<<char::utf8, rest::binary>>, remaining, acc) do
    char_bin = <<char::utf8>>
    size = byte_size(char_bin)

    if size <= remaining do
      do_truncate_utf8(rest, remaining - size, <<acc::binary, char_bin::binary>>)
    else
      acc
    end
  end

  defp do_truncate_utf8(_rest, _remaining, acc), do: acc

  defp valid_name?(value), do: is_binary(value) and byte_size(value) in 1..@max_name_bytes

  defp valid_partitions?([]), do: false

  defp valid_partitions?(list) when is_list(list),
    do:
      match?(
        {:ok, _count},
        BoundedListValidator.validate(list, @max_partitions, &valid_name?/1, nil)
      )

  defp valid_partitions?(_other), do: false

  defp valid_timeout?(:infinity), do: true
  defp valid_timeout?(ms), do: is_integer(ms) and ms > 0
end
