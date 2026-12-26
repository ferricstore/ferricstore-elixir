defmodule FerricStore.SDK.Native.WaitingLanes do
  @moduledoc false

  # Gives each request that may wait at the server a lane of its own. The server
  # does the requests of a lane one after the other, so one that waits would
  # hold up all that come after it there. The lane is free again when the server
  # has answered.

  # Far from the lanes of all other requests.
  @first 0x100000
  # Half of the 1,024 lanes that a server allows a connection.
  @max 512

  @typedoc """
  The lane of a request. One that may wait at the server names the lane it takes
  when no other is free, and for how many milliseconds it may wait.
  """
  @type lane :: non_neg_integer() | {:waiting, non_neg_integer(), pos_integer() | :infinity}

  @spec max() :: pos_integer()
  def max, do: @max

  @doc "The most lanes to use, on a server that allows a connection `server_lanes`."
  @spec max(term()) :: non_neg_integer()
  def max(server_lanes) when is_integer(server_lanes) and server_lanes > 0,
    do: min(@max, div(server_lanes, 2))

  def max(_unknown), do: @max

  @spec lane_id(map(), lane()) :: non_neg_integer()
  def lane_id(state, {:waiting, shared, _wait}) do
    last = @first + state.max_waiting_lanes - 1
    Enum.find(@first..last//1, shared, &(not is_map_key(state.pending_lanes, &1)))
  end

  def lane_id(_state, lane_id), do: lane_id

  @doc """
  How long the server may take for a request beyond the time it takes for others.
  A caller may give up on it earlier. `:infinity` means the server may wait until
  another command unblocks it or the connection closes.
  """
  @spec wait_ms(lane()) :: non_neg_integer() | :infinity
  def wait_ms({:waiting, _shared, wait}) when is_integer(wait) or wait == :infinity, do: wait
  def wait_ms(_lane), do: 0
end
