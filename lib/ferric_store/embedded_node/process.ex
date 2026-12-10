defmodule FerricStore.EmbeddedNode.Process do
  @moduledoc false

  @output_tail_bytes 16 * 1024
  @stdin_stop_ms 2_000
  @poll_interval_ms 25
  @ready_regex ~r/^READY port=(\d+)/m

  @spec open(binary(), [binary()]) :: {:ok, port(), pos_integer() | nil} | {:error, term()}
  def open(binary, args) when is_binary(binary) and is_list(args) do
    port =
      Port.open(
        {:spawn_executable, binary},
        [
          :binary,
          :exit_status,
          :stderr_to_stdout,
          {:line, 4096},
          {:args, args},
          {:env, [{~c"FERRICSTORE_STOP_WITH_STDIN", ~c"true"}]}
        ]
      )

    os_pid =
      case Port.info(port, :os_pid) do
        {:os_pid, pid} when is_integer(pid) -> pid
        _other -> nil
      end

    {:ok, port, os_pid}
  rescue
    error -> {:error, {:spawn_failed, Exception.message(error)}}
  end

  @spec await_ready(port(), pos_integer() | nil, pos_integer(), binary()) ::
          {:ok, pos_integer()} | {:error, term()}
  def await_ready(port, os_pid, timeout_ms, binary) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    wait_loop(port, os_pid, deadline, "", timeout_ms, binary)
  end

  @spec stop(port() | nil, pos_integer() | nil, pos_integer()) :: :ok
  def stop(port, os_pid, stop_timeout_ms) do
    close_port(port)
    if is_integer(os_pid) and alive?(os_pid), do: stop_os_process(os_pid, stop_timeout_ms)
    :ok
  end

  defp stop_os_process(os_pid, stop_timeout_ms) do
    unless wait_exit(os_pid, @stdin_stop_ms) do
      terminate_os_process(os_pid, stop_timeout_ms)
    end
  end

  defp terminate_os_process(os_pid, stop_timeout_ms) do
    send_signal(os_pid, "-TERM")

    unless wait_exit(os_pid, stop_timeout_ms) do
      send_signal(os_pid, "-KILL")
      _ = wait_exit(os_pid, 1_000)
    end
  end

  @spec append_tail(binary(), binary()) :: binary()
  def append_tail(acc, chunk) do
    combined = acc <> chunk

    if byte_size(combined) > @output_tail_bytes do
      binary_part(combined, byte_size(combined) - @output_tail_bytes, @output_tail_bytes)
    else
      combined
    end
  end

  defp wait_loop(port, os_pid, deadline, output, timeout_ms, binary) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {^port, {:data, {:eol, line}}} ->
        next = append_tail(output, line <> "\n")
        check_ready(port, os_pid, deadline, next, timeout_ms, binary)

      {^port, {:data, {:noeol, chunk}}} ->
        next = append_tail(output, chunk)
        check_ready(port, os_pid, deadline, next, timeout_ms, binary)

      {^port, {:exit_status, code}} ->
        {:error, {:node_exited_before_ready, code, String.trim(output)}}
    after
      remaining ->
        stop(port, os_pid, 1_000)
        {:error, {:start_timeout, timeout_ms, binary, String.trim(output)}}
    end
  end

  defp check_ready(port, os_pid, deadline, output, timeout_ms, binary) do
    case Regex.run(@ready_regex, output) do
      [_full, port_str] ->
        {:ok, String.to_integer(port_str)}

      nil ->
        wait_loop(port, os_pid, deadline, output, timeout_ms, binary)
    end
  end

  defp close_port(port) when is_port(port) do
    if Port.info(port) != nil, do: Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp close_port(_port), do: :ok

  defp alive?(os_pid) do
    case System.cmd("kill", ["-0", Integer.to_string(os_pid)], stderr_to_stdout: true) do
      {_out, 0} -> true
      _other -> false
    end
  rescue
    _error -> false
  end

  defp send_signal(os_pid, signal) do
    _ = System.cmd("kill", [signal, Integer.to_string(os_pid)], stderr_to_stdout: true)
    :ok
  rescue
    _error -> :ok
  end

  defp wait_exit(os_pid, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    poll_exit(os_pid, deadline)
  end

  defp poll_exit(os_pid, deadline) do
    cond do
      not alive?(os_pid) ->
        true

      System.monotonic_time(:millisecond) >= deadline ->
        false

      true ->
        receive do
        after
          @poll_interval_ms -> poll_exit(os_pid, deadline)
        end
    end
  end
end
