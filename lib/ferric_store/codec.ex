defmodule FerricStore.Codec do
  @moduledoc """
  Turns Elixir values into bytes and back, for payloads, results and named values of
  Flows.

  The server stores bytes and does not look into them. A queue or a workflow takes the
  codec with its `:codec` option and uses it for everything it writes and reads.

  Three come with the SDK:

    * `FerricStore.Codec.Raw` - binaries as they are. The one used unless you choose.
    * `FerricStore.Codec.JSON` - for workers in several languages.
    * `FerricStore.Codec.Term` - any Elixir term, for Elixir on both sides.

  Whoever writes a Flow and whoever takes it must use the same codec.

      orders = FerricStore.Queue.new(client, "order", codec: FerricStore.Codec.JSON)

      FerricStore.Queue.enqueue(orders, "order-1001", payload: %{"total" => 49.9})

  ## A codec of your own

  Any module with these two functions is a codec, such as one that compresses:

      defmodule MyApp.GzipCodec do
        @behaviour FerricStore.Codec

        @impl true
        def encode(value), do: value |> :erlang.term_to_binary() |> :zlib.gzip()

        @impl true
        def decode(bytes), do: bytes |> :zlib.gunzip() |> :erlang.binary_to_term([:safe])
      end
  """

  @doc """
  Turns a value into the bytes to store.

  May raise for a value it cannot encode; the call that needed it then returns an error
  and nothing is sent.

  ## Examples

      # Text and numbers become text, everything else is refused.
      def encode(value) when is_binary(value) or is_integer(value), do: to_string(value)
  """
  @callback encode(term()) :: binary()

  @doc """
  Turns stored bytes back into a value.

  It gets what `encode/1` returned. May raise for bytes it cannot read, for example from
  a producer with another codec; the call then returns an error.

  ## Examples

      def decode(bytes), do: Jason.decode!(bytes)
  """
  @callback decode(binary()) :: term()
end

defmodule FerricStore.Codec.Raw do
  @moduledoc """
  Raw binary codec. Non-binary values are converted with `to_string/1`.
  """

  @behaviour FerricStore.Codec

  @impl true
  def encode(value) when is_binary(value), do: value
  def encode(value), do: to_string(value)

  @impl true
  def decode(value), do: value
end

defmodule FerricStore.Codec.Term do
  @moduledoc """
  Erlang external term codec for Elixir-only applications.

  Use this when producers and workers are Elixir services. For cross-language
  workflows, prefer an explicit JSON/MessagePack codec in your application.
  """

  @behaviour FerricStore.Codec

  @impl true
  def encode(value), do: :erlang.term_to_binary(value)

  @impl true
  def decode(<<131, 80, _compressed::binary>>),
    do: raise(ArgumentError, "compressed external terms are not accepted")

  def decode(value) when is_binary(value) do
    case :erlang.binary_to_term(value, [:safe, :used]) do
      {term, used} when used == byte_size(value) -> term
      {_term, _used} -> raise ArgumentError, "external term contains trailing bytes"
    end
  end
end

defmodule FerricStore.Codec.JSON do
  @moduledoc """
  Cross-language JSON codec backed by `Jason`, matching `JsonCodec` in the
  Python and TypeScript SDKs.
  """

  @behaviour FerricStore.Codec

  @impl true
  def encode(value), do: Jason.encode!(value)

  @impl true
  def decode(value) when is_binary(value), do: Jason.decode!(value)
end
