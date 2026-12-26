defmodule FerricStore.Protocol do
  @moduledoc """
  Turns requests into the bytes of the FerricStore native protocol, and replies back.

  The client does this for you. The module is for tools that read or write the protocol
  themselves, such as a proxy, a load generator or a test server. Nothing here talks to a
  server.

      get = FerricStore.Protocol.opcode(:get)
      frame = FerricStore.Protocol.encode_request(get, 1, %{"key" => "price:mug"})
      <<"FSNP", _rest_of_header::binary-size(20), _body::binary>> = frame

  A message is a *frame*: a header of 24 bytes and a body. The header holds, as unsigned
  numbers with the highest byte first: the four letters `FSNP`, the version (1 byte), flags
  (1 byte), the lane (4 bytes), the operation (2 bytes), the number of the request (8 bytes)
  and the length of the body (4 bytes). The body of a reply starts with a status of 2 bytes,
  and the rest is one value.
  """

  alias FerricStore.Protocol.{
    CommandPayload,
    FlowBatchCodec,
    FrameCodec,
    Opcodes,
    PipelinePayload,
    ResponseDecoder,
    ValueCodec
  }

  @typedoc """
  What the header of a reply says: its `:flags`, the `:lane_id`, the `:opcode` and the
  `:request_id` of the request it answers, and the `:body_length` in bytes.
  """
  @type frame :: %{
          flags: non_neg_integer(),
          lane_id: non_neg_integer(),
          opcode: non_neg_integer(),
          request_id: non_neg_integer(),
          body_length: non_neg_integer()
        }

  @doc """
  The four letters that every frame starts with.

  ## Examples

      iex> FerricStore.Protocol.magic()
      "FSNP"
  """
  def magic, do: FrameCodec.magic()

  @doc """
  The version byte of a request.

  ## Examples

      iex> FerricStore.Protocol.request_version()
      1
  """
  def request_version, do: FrameCodec.request_version()

  @doc """
  The version byte of a reply: that of a request with the highest bit set.

  ## Examples

      iex> FerricStore.Protocol.response_version()
      129
  """
  def response_version, do: FrameCodec.response_version()

  @doc """
  The length of a header in bytes. Read this many, then as many as it says.

  ## Examples

      iex> FerricStore.Protocol.header_size()
      24
  """
  def header_size, do: FrameCodec.header_size()

  @doc """
  The status at the start of a reply's body that stands for success.

  ## Examples

      iex> FerricStore.Protocol.status_ok()
      0
  """
  def status_ok, do: FrameCodec.status_ok()

  @doc """
  The flag of a body in a compact form of its operation, not in the usual value format.

  ## Examples

      iex> FerricStore.Protocol.flag_custom_payload()
      2
  """
  def flag_custom_payload, do: FrameCodec.flag_custom_payload()

  @doc """
  The flag of a body that is compressed.

  ## Examples

      iex> FerricStore.Protocol.flag_compressed()
      8
  """
  def flag_compressed, do: FrameCodec.flag_compressed()

  @doc """
  The flag of a request that the server shall not answer.

  ## Examples

      iex> FerricStore.Protocol.flag_no_reply()
      16
  """
  def flag_no_reply, do: FrameCodec.flag_no_reply()

  @doc """
  The flag of a reply that goes on in a further frame.

  ## Examples

      iex> FerricStore.Protocol.flag_more_chunks()
      32
  """
  def flag_more_chunks, do: FrameCodec.flag_more_chunks()

  @doc """
  The number of an operation, by its name. Raises `ArgumentError` for an unknown one.

  ## Examples

      iex> FerricStore.Protocol.opcode(:get)
      257
  """
  def opcode(name) when is_atom(name), do: Opcodes.fetch!(name)

  @doc """
  Marks bytes as a body that is encoded already, for `encode_request/4`.

  ## Examples

      iex> FerricStore.Protocol.custom_payload(<<150, 0>>)
      {:custom_payload, <<150, 0>>}
  """
  def custom_payload(payload) when is_binary(payload) or is_list(payload),
    do: {:custom_payload, payload}

  @doc false
  def payload_or_empty(nil), do: %{}
  def payload_or_empty(payload), do: payload

  @doc """
  Builds the frame of a request, header and body.

  `opcode` is its number, `request_id` a number of yours that the reply repeats, and
  `payload` a map, or what `custom_payload/1` returned. Options:

    * `:lane_id` - the lane, `1` unless given. The server answers requests of one lane in
      order.
    * `:flags` - more flags, as one number.
    * `:max_body_bytes` - raise an exception for a longer body. No limit unless given.

  ## Examples

      iex> frame = FerricStore.Protocol.encode_request(257, 7, %{"key" => "price:mug"})
      iex> {binary_part(frame, 0, 4), byte_size(frame)}
      {"FSNP", 50}
  """
  def encode_request(opcode, request_id, payload, opts \\ []),
    do: FrameCodec.encode_request(opcode, request_id, payload, opts)

  @doc false
  def encode_request_iodata(opcode, request_id, payload, opts \\ []),
    do: FrameCodec.encode_request_iodata(opcode, request_id, payload, opts)

  @doc """
  Encodes the creation of many Flows in its short form.

  `payload` is the map of the operation, with text keys. Returns `{:ok, bytes}`, or
  `:error` if it holds something the short form has no place for; then send the map.

  ## Examples

      iex> payload = %{
      ...>   "type" => "email",
      ...>   "state" => "queued",
      ...>   "now_ms" => 0,
      ...>   "run_at_ms" => 0,
      ...>   "items" => [["mail-1", "Hello Ann"]]
      ...> }
      iex> {:ok, bytes} = FerricStore.Protocol.compact_flow_create_many_payload(payload)
      iex> is_binary(bytes)
      true
      iex> FerricStore.Protocol.compact_flow_create_many_payload(Map.put(payload, "priority", 2))
      :error
  """
  def compact_flow_create_many_payload(payload), do: FlowBatchCodec.create_many_payload(payload)

  @doc false
  def compact_flow_create_many_iodata_payload(payload),
    do: FlowBatchCodec.create_many_iodata_payload(payload)

  @doc false
  def compact_flow_create_many_iodata_payload(payload, item_count),
    do: FlowBatchCodec.create_many_iodata_payload(payload, item_count)

  @doc """
  Encodes the creation of many Flows without payloads, from their ids.

  `partition_key` is the partition of all of them, or `nil`. The options `:now_ms` and
  `:run_at_ms` are the present time unless given. Returns `{:ok, bytes}` or `:error`.

  ## Examples

      iex> {:ok, bytes} =
      ...>   FerricStore.Protocol.compact_flow_create_many_ids_payload("email", "queued", "acme", ["mail-1", "mail-2"])
      iex> is_binary(bytes)
      true
  """
  def compact_flow_create_many_ids_payload(type, state, partition_key, ids, opts \\ []),
    do: FlowBatchCodec.create_many_ids_payload(type, state, partition_key, ids, opts)

  @doc false
  def compact_flow_create_many_ids_iodata_payload(type, state, partition_key, ids, opts \\ []),
    do: FlowBatchCodec.create_many_ids_iodata_payload(type, state, partition_key, ids, opts)

  @doc """
  Encodes the completion of many Flows in its short form.

  Each item is a list of the id, the lease token and the fencing token. Returns
  `{:ok, bytes}`, or `:error` if the map holds something the short form has no place for.

  ## Examples

      iex> payload = %{"now_ms" => 0, "items" => [["mail-1", "w1:1798149438117:1", 1]]}
      iex> {:ok, bytes} = FerricStore.Protocol.compact_flow_complete_many_payload(payload)
      iex> is_binary(bytes)
      true
  """
  def compact_flow_complete_many_payload(payload),
    do: FlowBatchCodec.complete_many_payload(payload)

  @doc false
  def compact_flow_complete_many_iodata_payload(payload),
    do: FlowBatchCodec.complete_many_iodata_payload(payload)

  @doc false
  def compact_flow_complete_many_iodata_payload(payload, item_count),
    do: FlowBatchCodec.complete_many_iodata_payload(payload, item_count)

  @doc """
  Encodes the reading of many stored values in its short form.

  Returns `{:ok, bytes}` or `:error`.

  ## Examples

      iex> {:ok, bytes} =
      ...>   FerricStore.Protocol.compact_flow_value_mget_payload(%{"refs" => ["f:1"], "max_bytes" => 1024})
      iex> is_binary(bytes)
      true
  """
  def compact_flow_value_mget_payload(payload),
    do: FlowBatchCodec.value_mget_payload(payload)

  @doc false
  def compact_flow_value_mget_iodata_payload(payload),
    do: FlowBatchCodec.value_mget_iodata_payload(payload)

  @doc """
  Reads the header of a reply, 24 bytes.

  Returns `{:ok, frame}`, or `{:error, reason}` for bytes that are not a reply of this
  protocol.

  ## Examples

      iex> header = <<"FSNP", 129, 0, 1::32, 257::16, 7::64, 3::32>>
      iex> {:ok, frame} = FerricStore.Protocol.decode_response_header(header)
      iex> {frame.request_id, frame.body_length}
      {7, 3}
      iex> FerricStore.Protocol.decode_response_header("HTTP/1.1")
      {:error, :invalid_header}
  """
  def decode_response_header(header), do: FrameCodec.decode_response_header(header)

  @doc """
  Reads the body of a reply.

  `flags` and `opcode` are those of its header. Returns `{:ok, value}`, or an error with
  the status of the reply and its details. Normal (`status_ok/0`) maps reject duplicate
  keys; error frames keep the first value of a duplicate key so governance refusals from
  FerricStore 0.12.26 and older decode cleanly.

  ## Examples

      iex> body = <<FerricStore.Protocol.status_ok()::16>> <> FerricStore.Protocol.encode_value("9.90")
      iex> FerricStore.Protocol.decode_response_body(0, 257, body)
      {:ok, "9.90"}
  """
  def decode_response_body(flags, opcode, body),
    do: FrameCodec.decode_response_body(flags, opcode, body)

  @doc false
  def decode_compact_response_payload(opcode, payload) when is_binary(payload),
    do: ResponseDecoder.decode_compact(opcode, payload)

  @doc false
  def decode_compact_response_payload(opcode, payload, response_context) when is_binary(payload),
    do: ResponseDecoder.decode_compact(opcode, payload, response_context)

  @doc """
  Builds the payload of any server command, for the operation `:command_exec`.

  The option `:request_context` adds a map about the caller, as a trusted proxy does.

  ## Examples

      iex> FerricStore.Protocol.command_payload("TTL", ["session:8f2c"])
      %{"command" => "TTL", "args" => ["session:8f2c"]}
  """
  def command_payload(command, args \\ [], opts \\ []) when is_list(args),
    do: CommandPayload.build(command, args, opts)

  @doc false
  def command_payload_result(command, args \\ [], opts \\ []),
    do: CommandPayload.build_result(command, args, opts)

  @doc """
  Builds the payload of several commands, for the operation `:pipeline`.

  The options are `:return`, `:compact` for short answers, and `:request_context`. Raises
  `ArgumentError` for a command that is not a list.

  ## Examples

      iex> payload = FerricStore.Protocol.pipeline_payload([["GET", "price:mug"], ["PING"]])
      iex> length(payload["commands"])
      2
  """
  def pipeline_payload(commands, opts \\ []) when is_list(commands),
    do: PipelinePayload.build(commands, opts)

  @doc false
  def pipeline_payload_result(commands, opts \\ []),
    do: PipelinePayload.build_result(commands, opts)

  @doc """
  Turns a value into bytes: a map, list, text, number, boolean or `nil`.

  ## Examples

      iex> FerricStore.Protocol.encode_value(true)
      <<1>>
  """
  def encode_value(value), do: ValueCodec.encode(value)

  @doc """
  Reads the first value of some bytes and returns the rest.

  Returns `{:ok, value, rest}`, or `{:error, reason}` for bytes that are not a value
  (including maps with duplicate keys).

  ## Examples

      iex> bytes = FerricStore.Protocol.encode_value(["paid", 49]) <> "more"
      iex> FerricStore.Protocol.decode_value(bytes)
      {:ok, ["paid", 49], "more"}
  """
  def decode_value(bytes), do: ValueCodec.decode(bytes)
end
