defmodule FerricStore.Flow.ChildSpecEncoder do
  @moduledoc false

  import FerricStore.Flow.Payload.Normalize,
    only: [encode_value_map: 2, put_if_present: 3, stringify_map: 1]

  alias FerricStore.Types

  @spec encode_children(term(), module()) :: {:ok, [map()]} | {:error, term()}
  def encode_children([], _codec), do: {:error, {:invalid_children, :empty}}

  def encode_children(children, codec) when is_list(children) do
    children
    |> Enum.reduce_while({:ok, []}, fn child, {:ok, acc} ->
      case encode_child(child, codec) do
        {:ok, encoded} -> {:cont, {:ok, [encoded | acc]}}
        :error -> {:halt, {:error, {:invalid_child, child}}}
      end
    end)
    |> case do
      {:ok, encoded} -> {:ok, Enum.reverse(encoded)}
      error -> error
    end
  end

  def encode_children(children, _codec), do: {:error, {:invalid_children, children}}

  @spec put_shared_options(map(), keyword(), module()) :: map()
  def put_shared_options(payload, opts, codec) do
    payload
    |> put_if_present("attributes", stringify_map(Keyword.get(opts, :attributes)))
    |> put_if_present("values", encode_value_map(codec, Keyword.get(opts, :values)))
    |> put_if_present("value_refs", stringify_map(Keyword.get(opts, :value_refs)))
    |> put_if_present("retention_ttl_ms", Keyword.get(opts, :retention_ttl_ms))
  end

  defp encode_child(child, codec) when is_list(child) or is_map(child) do
    child = Map.new(child)

    with id when is_binary(id) and id != "" <- Types.get(child, :id),
         type when is_binary(type) and type != "" <- Types.get(child, :type) do
      encoded =
        %{"id" => id, "type" => type}
        |> put_if_present("state", Types.get(child, :state))
        |> put_if_present("payload", encode_payload(codec, Types.get(child, :payload)))
        |> put_if_present("partition_key", Types.get(child, :partition_key))
        |> put_if_present("priority", Types.get(child, :priority))
        |> put_if_present("run_at_ms", Types.get(child, :run_at_ms))
        |> put_if_present("attributes", stringify_map(Types.get(child, :attributes)))
        |> put_if_present("values", encode_value_map(codec, Types.get(child, :values)))
        |> put_if_present("value_refs", stringify_map(Types.get(child, :value_refs)))

      {:ok, encoded}
    else
      _invalid -> :error
    end
  end

  defp encode_child(_child, _codec), do: :error

  defp encode_payload(_codec, nil), do: nil
  defp encode_payload(codec, payload), do: codec.encode(payload)
end
