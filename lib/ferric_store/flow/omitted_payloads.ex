defmodule FerricStore.Flow.OmittedPayloads do
  @moduledoc false
  # Fills the payloads a claim left out because they exceed the inline limit
  # (64 KiB), reading them by reference in one FLOW.VALUE.MGET with max_bytes at
  # the largest size: a server may otherwise apply its inline limit there too.
  # A claim that declined payloads or capped them with :payload_max_bytes keeps
  # the omission.

  alias FerricStore.Flow.ValueCommands

  @read_options [:codec, :timeout, :call_timeout, :lane_id]

  @spec fill(term(), term(), keyword()) :: term()
  def fill(jobs, client, opts) when is_list(jobs) do
    if Keyword.get(opts, :payload) == false or Keyword.get(opts, :payload_max_bytes) != nil do
      jobs
    else
      jobs
      |> Enum.with_index()
      |> Enum.filter(fn {job, _index} -> omitted?(job) end)
      |> read(jobs, client, opts)
    end
  end

  def fill(other, _client, _opts), do: other

  defp read([], jobs, _client, _opts), do: jobs

  defp read(omitted, jobs, client, opts) do
    refs = Enum.map(omitted, fn {job, _index} -> text(job["payload_ref"]) end)
    largest = omitted |> Enum.map(fn {job, _index} -> size(job) end) |> Enum.max()

    read_opts =
      opts
      |> Keyword.take(@read_options)
      |> then(&if largest > 0, do: Keyword.put(&1, :max_bytes, largest), else: &1)

    case ValueCommands.mget(client, refs, read_opts) do
      values when is_list(values) and length(values) == length(refs) ->
        put_payloads(jobs, omitted, values)

      {:error, _reason} = error ->
        error

      other ->
        {:error, {:invalid_omitted_payloads, other}}
    end
  end

  defp put_payloads(jobs, omitted, values) do
    payloads =
      omitted
      |> Enum.zip(values)
      |> Enum.reject(fn {_omitted, value} -> is_nil(value) end)
      |> Map.new(fn {{_job, index}, value} -> {index, value} end)

    jobs
    |> Enum.with_index()
    |> Enum.map(fn {job, index} -> put_payload(job, Map.fetch(payloads, index)) end)
  end

  defp put_payload(job, {:ok, payload}), do: Map.put(job, "payload", payload)
  defp put_payload(job, :error), do: job

  defp omitted?(job) when is_map(job) do
    job["payload_omitted"] in [true, 1, "true"] and is_nil(job["payload"]) and
      job["payload_ref"] not in [nil, ""]
  end

  defp omitted?(_job), do: false

  defp size(job) do
    case job["payload_size"] do
      size when is_integer(size) -> size
      _other -> 0
    end
  end

  defp text(ref) when is_binary(ref), do: ref
  defp text(ref), do: to_string(ref)
end
