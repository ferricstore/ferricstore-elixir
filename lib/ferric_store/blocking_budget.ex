defmodule FerricStore.BlockingBudget do
  @moduledoc false

  # How long a request may wait at the server before it is answered: that much
  # more time the client has to give it, and the commands behind it on the same
  # lane would have to wait with it.

  alias FerricStore.BlockingBudget.Command
  alias FerricStore.Protocol.{CommandName, CommandSpec, PipelineRequest}
  alias FerricStore.{Timeout, Types}

  @command_exec_opcode CommandSpec.fetch!(:command_exec).opcode
  @pipeline_opcode CommandSpec.fetch!(:pipeline).opcode
  @fetch_or_compute_opcode CommandSpec.fetch!(:fetch_or_compute).opcode
  @claim_opcodes [
    CommandSpec.fetch!(:flow_claim_due).opcode,
    CommandSpec.fetch!(:flow_schedule_fire_due).opcode
  ]
  @max_command_exec_depth 8
  @max_finite_timeout Timeout.max_finite()

  @type t :: {:extend, non_neg_integer()} | :disable_default

  @spec for_request(non_neg_integer(), term()) :: t()
  def for_request(opcode, payload), do: request_budget(opcode, payload, 0)

  @doc "The wait of a claim, whose payload says `block_ms`."
  @spec for_claim(map()) :: t()
  def for_claim(payload), do: field_budget(payload, "block_ms")

  defp request_budget(@pipeline_opcode, %PipelineRequest{commands: commands}, _depth),
    do: pipeline_budget(commands)

  defp request_budget(@command_exec_opcode, payload, depth),
    do: command_exec_budget(payload, depth)

  defp request_budget(@fetch_or_compute_opcode, payload, _depth),
    do: positive_field_budget(payload, "ttl_ms")

  defp request_budget(opcode, payload, _depth) when opcode in @claim_opcodes,
    do: for_claim(payload)

  defp request_budget(_opcode, _payload, _depth), do: {:extend, 0}

  defp field_budget(payload, field) when is_map(payload) and not is_struct(payload),
    do: payload |> Types.get(field) |> Command.duration_budget(1)

  defp field_budget(_payload, _field), do: {:extend, 0}

  defp positive_field_budget(payload, field) when is_map(payload) and not is_struct(payload),
    do: payload |> Types.get(field) |> Command.positive_duration_budget(1)

  defp positive_field_budget(_payload, _field), do: {:extend, 0}

  defp command_exec_budget(payload, depth) when is_map(payload) do
    command = Types.get(payload, "command")
    args = Types.get(payload, "args")

    if is_binary(command) and is_list(args),
      do: command_budget([command | args], depth),
      else: {:extend, 0}
  rescue
    ArgumentError -> {:extend, 0}
  end

  defp command_exec_budget(_payload, _depth), do: {:extend, 0}

  defp pipeline_budget(commands) when is_list(commands) do
    Enum.reduce_while(commands, {:extend, 0}, fn command, accumulated ->
      case merge_budget(accumulated, command_budget(command, 0)) do
        :disable_default = disabled -> {:halt, disabled}
        budget -> {:cont, budget}
      end
    end)
  end

  defp pipeline_budget(_commands), do: {:extend, 0}

  defp command_budget(_command, depth) when depth >= @max_command_exec_depth,
    do: :disable_default

  defp command_budget([command | args], depth) when is_binary(command) and is_list(args) do
    case CommandName.normalize(command) do
      {:ok, "COMMAND_EXEC"} -> command_budget(args, depth + 1)
      {:ok, normalized} -> Command.for_command(normalized, args)
      {:error, _reason} -> {:extend, 0}
    end
  end

  defp command_budget(command, depth) when is_map(command) do
    opcode = Types.get(command, "opcode")
    body = Types.get(command, "body")

    if is_map(body), do: request_budget(opcode, body, depth + 1), else: {:extend, 0}
  rescue
    ArgumentError -> {:extend, 0}
  end

  defp command_budget(_command, _depth), do: {:extend, 0}

  defp merge_budget(:disable_default, _budget), do: :disable_default
  defp merge_budget(_budget, :disable_default), do: :disable_default

  defp merge_budget({:extend, first}, {:extend, second}) do
    if second > @max_finite_timeout - first,
      do: :disable_default,
      else: {:extend, first + second}
  end
end
