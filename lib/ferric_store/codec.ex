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
  Stores binaries as they are. This is the codec of a queue or workflow unless you
  choose another.

  Use it when you encode the content yourself, or when it is a file or plain text.
  Numbers and atoms are stored as text and come back as text: `42` is read as `"42"`.
  A map, a tuple or a list that is not text cannot be stored; the call that needed it
  returns `{:flow_codec_encode_failed, FerricStore.Codec.Raw}`.

      iex> FerricStore.Codec.Raw.encode("3 books")
      "3 books"

      iex> FerricStore.Codec.Raw.encode(42)
      "42"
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
  Stores any Elixir term, for programs that are Elixir on both sides.

  Atoms, tuples, dates and structs come back as they were. Workers in another language
  cannot read it; use `FerricStore.Codec.JSON` for those. The same term is the same bytes
  in every program that runs on the same release of Erlang/OTP.

  Reading is strict. An atom that this node has never seen, compressed terms and extra
  bytes at the end are refused with an `ArgumentError`, so stored bytes cannot fill the
  atom table.

      iex> bytes = FerricStore.Codec.Term.encode({:ship, ~D[2026-01-31]})
      iex> FerricStore.Codec.Term.decode(bytes)
      {:ship, ~D[2026-01-31]}
  """

  @behaviour FerricStore.Codec

  @impl true
  def encode(value), do: :erlang.term_to_binary(value, [:deterministic])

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
  Stores values as JSON, for workers in several languages.

  It writes what `JsonCodec` of the Python and TypeScript SDKs reads. Keys and atoms
  come back as text (including `nil` as `"nil"` via `Atom.to_string/1`), and a value
  that JSON cannot hold, such as a tuple, is refused. The keys of a map are sorted
  deterministically (including mixed string and atom keys), so that the same value is
  the same text in every program; those inside a struct come in the order that its
  encoder gives them.

      iex> FerricStore.Codec.JSON.encode(%{order: 1001, items: ["book"]})
      ~s({"items":["book"],"order":1001})

      iex> bytes = ~s({"items":["book"],"order":1001})
      iex> FerricStore.Codec.JSON.decode(bytes)
      %{"order" => 1001, "items" => ["book"]}
  """

  @behaviour FerricStore.Codec

  @impl true
  def encode(value), do: value |> ordered() |> Jason.encode!()

  @impl true
  def decode(value) when is_binary(value), do: Jason.decode!(value)

  # A map with atoms as keys has the order in which this program first met them.
  defp ordered(map) when is_map(map) and not is_struct(map) do
    map
    |> Enum.map(fn {key, value} ->
      encoded_key = json_key(key)
      {key_sort(key, encoded_key), {encoded_key, ordered(value)}}
    end)
    |> Enum.sort_by(&elem(&1, 0))
    |> Enum.map(&elem(&1, 1))
    |> Jason.OrderedObject.new()
  end

  defp ordered([value | rest]), do: [ordered(value) | ordered(rest)]
  defp ordered(value), do: value

  defp json_key(key) when is_binary(key), do: key
  defp json_key(key) when is_atom(key), do: Atom.to_string(key)
  defp json_key(key), do: to_string(key)

  defp key_sort(key, encoded) when is_binary(key), do: {encoded, 0, encoded}
  defp key_sort(key, encoded) when is_atom(key), do: {encoded, 1, encoded}
  defp key_sort(key, encoded), do: {encoded, 2, key}
end
