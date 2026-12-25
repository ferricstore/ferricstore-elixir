defmodule FerricStore.Flow.CodecError do
  @moduledoc false

  alias FerricStore.Error

  defexception [:codec, :operation]

  @impl true
  def message(error), do: "Flow codec #{error.operation} failed for #{inspect(error.codec)}"

  @doc "Why the Flow fails whose handler returned what its codec does not take; `nil` for other answers."
  @spec unstorable(term()) :: binary() | nil
  def unstorable({:error, %Error{raw: {:flow_codec_encode_failed, codec}}}),
    do: "what the handler returned cannot be stored: #{inspect(codec)} cannot encode it"

  def unstorable(_answer), do: nil
end
