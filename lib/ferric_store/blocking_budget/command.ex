defmodule FerricStore.BlockingBudget.Command do
  @moduledoc false

  # How long a command in its text form may wait at the server.

  alias FerricStore.{BlockingBudget, Timeout}
  alias FerricStore.Protocol.CommandName

  @max_finite_timeout Timeout.max_finite()

  @spec for_command(binary(), list()) :: BlockingBudget.t()
  def for_command(command, args)
      when command in ["BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BZPOPMIN", "BZPOPMAX"] do
    args |> List.last() |> duration_budget(1_000)
  end

  def for_command(command, [timeout | _args]) when command in ["BLMPOP", "BZMPOP"],
    do: duration_budget(timeout, 1_000)

  def for_command(command, args) when command in ["XREAD", "XREADGROUP"],
    do: stream_budget(command, args)

  def for_command(command, [_copies, _more | _rest] = args) when command in ["WAIT", "WAITAOF"],
    do: args |> List.last() |> duration_budget(1)

  # Another caller may be making the value: the server waits for it no longer
  # than the value may live. A ttl_ms of 0 is not an endless wait.
  def for_command("FETCH_OR_COMPUTE", [_key, ttl_ms | _hint]),
    do: positive_duration_budget(ttl_ms, 1)

  def for_command("FLOW.CLAIM_DUE", [_type | args]), do: claim_budget(args)
  def for_command("FLOW.SCHEDULE.FIRE_DUE", args), do: claim_budget(args)

  def for_command(_command, _args), do: {:extend, 0}

  @doc "The budget of a wait of `value` units of `unit_ms` milliseconds; 0 has no end."
  @spec duration_budget(term(), pos_integer()) :: BlockingBudget.t()
  def duration_budget(nil, _unit_ms), do: {:extend, 0}

  def duration_budget(value, unit_ms) do
    case non_negative_number(value) do
      {:ok, number} when number == 0 ->
        :disable_default

      {:ok, number} when number > 0 ->
        extension_budget(number, unit_ms)

      :error ->
        {:extend, 0}
    end
  end

  @doc "The budget of a positive wait of `value` units of `unit_ms` milliseconds; 0 does not wait."
  @spec positive_duration_budget(term(), pos_integer()) :: BlockingBudget.t()
  def positive_duration_budget(nil, _unit_ms), do: {:extend, 0}

  def positive_duration_budget(value, unit_ms) do
    case non_negative_number(value) do
      {:ok, number} when number > 0 -> extension_budget(number, unit_ms)
      _zero_or_invalid -> {:extend, 0}
    end
  end

  defp claim_budget([option, value | rest]) do
    case CommandName.normalize(option) do
      {:ok, name} when name in ["BLOCK", "BLOCK_MS"] -> duration_budget(value, 1)
      _other -> claim_budget(rest)
    end
  end

  defp claim_budget(_args), do: {:extend, 0}

  defp stream_budget("XREADGROUP", [group, _name, _consumer | args]) do
    case CommandName.normalize(group) do
      {:ok, "GROUP"} -> stream_option_budget(args, true)
      _invalid -> {:extend, 0}
    end
  end

  defp stream_budget("XREAD", args), do: stream_option_budget(args, false)
  defp stream_budget(_command, _args), do: {:extend, 0}

  defp stream_option_budget([], _group?), do: {:extend, 0}

  defp stream_option_budget([option | args], group?) do
    case CommandName.normalize(option) do
      {:ok, "STREAMS"} ->
        {:extend, 0}

      {:ok, "COUNT"} ->
        skip_stream_option(args, group?)

      {:ok, "BLOCK"} ->
        case args do
          [timeout | _rest] -> duration_budget(timeout, 1)
          _missing -> {:extend, 0}
        end

      {:ok, "NOACK"} when group? ->
        stream_option_budget(args, group?)

      _unknown_or_invalid ->
        {:extend, 0}
    end
  end

  defp skip_stream_option([_value | rest], group?), do: stream_option_budget(rest, group?)
  defp skip_stream_option(_missing, _group?), do: {:extend, 0}

  defp non_negative_number(value) when is_integer(value) and value >= 0, do: {:ok, value}

  defp non_negative_number(value) when is_float(value) do
    if value >= 0 and value <= @max_finite_timeout, do: {:ok, value}, else: :error
  end

  defp non_negative_number(value) when is_binary(value) do
    case Integer.parse(value) do
      {number, ""} when number >= 0 -> {:ok, number}
      _not_integer -> parse_float(value)
    end
  end

  defp non_negative_number(_value), do: :error

  defp parse_float(value) do
    case Float.parse(value) do
      {number, ""} when number >= 0 and number <= @max_finite_timeout -> {:ok, number}
      _invalid -> :error
    end
  end

  defp extension_budget(number, unit_ms) do
    max = @max_finite_timeout

    if number > max / unit_ms do
      :disable_default
    else
      {:extend, trunc(number * unit_ms)}
    end
  end
end
