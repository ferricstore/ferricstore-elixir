defmodule FerricStore.PubSub.Message do
  @moduledoc """
  A Pub/Sub message received on a `FerricStore.PubSub.Session`.

  `kind` is `:message` for channel subscriptions (`SUBSCRIBE`), `:pmessage` for
  pattern subscriptions (`PSUBSCRIBE`), and `:smessage` for sharded Pub/Sub
  subscriptions (`SSUBSCRIBE`).
  """

  alias FerricStore.Codec.Raw
  alias FerricStore.Types

  @enforce_keys [:kind, :channel, :payload]
  defstruct [:kind, :channel, :pattern, :payload]

  @type kind :: :message | :pmessage | :smessage
  @type t :: %__MODULE__{
          kind: kind(),
          channel: binary(),
          pattern: binary() | nil,
          payload: term()
        }

  @spec decode(term(), module()) :: {:ok, t()} | :ignore
  def decode(frame, codec \\ Raw)

  def decode(["message", channel, payload], codec) when is_binary(channel),
    do:
      {:ok,
       %__MODULE__{kind: :message, channel: channel, payload: decode_payload(payload, codec)}}

  def decode(["smessage", channel, payload], codec) when is_binary(channel),
    do:
      {:ok,
       %__MODULE__{kind: :smessage, channel: channel, payload: decode_payload(payload, codec)}}

  def decode(["pmessage", pattern, channel, payload], codec)
      when is_binary(pattern) and is_binary(channel) do
    {:ok,
     %__MODULE__{
       kind: :pmessage,
       pattern: pattern,
       channel: channel,
       payload: decode_payload(payload, codec)
     }}
  end

  # The server sends each message as a PUBSUB_MESSAGE event that holds the
  # message in its payload.
  def decode(%{"event" => "PUBSUB_MESSAGE", "payload" => %{} = message}, codec),
    do: decode(message, codec)

  def decode(%{} = event, codec) do
    kind = Types.get(event, :kind) || Types.get(event, :event) || Types.get(event, :type)
    channel = Types.get(event, :channel)
    pattern = Types.get(event, :pattern)
    payload = Types.get(event, :payload) || Types.get(event, :message)
    decode_map_event(normalize_kind(kind), channel, pattern, payload, codec)
  end

  def decode(_other, _codec), do: :ignore

  defp decode_map_event(kind, channel, _pattern, payload, codec)
       when kind in [:message, :smessage] and is_binary(channel) do
    {:ok, %__MODULE__{kind: kind, channel: channel, payload: decode_payload(payload, codec)}}
  end

  defp decode_map_event(:pmessage, channel, pattern, payload, codec)
       when is_binary(channel) and is_binary(pattern) do
    {:ok,
     %__MODULE__{
       kind: :pmessage,
       pattern: pattern,
       channel: channel,
       payload: decode_payload(payload, codec)
     }}
  end

  defp decode_map_event(_kind, _channel, _pattern, _payload, _codec), do: :ignore

  defp normalize_kind(kind) when kind in [:message, :pmessage, :smessage], do: kind

  defp normalize_kind(kind) when is_binary(kind) do
    case String.downcase(kind) do
      "message" -> :message
      "pmessage" -> :pmessage
      "smessage" -> :smessage
      "pubsub_message" -> :message
      "pubsub_pmessage" -> :pmessage
      "pubsub_smessage" -> :smessage
      _other -> nil
    end
  end

  defp normalize_kind(_kind), do: nil

  defp decode_payload(nil, _codec), do: nil
  defp decode_payload(payload, Raw), do: payload
  defp decode_payload(payload, codec) when is_binary(payload), do: codec.decode(payload)
  defp decode_payload(payload, _codec), do: payload
end
