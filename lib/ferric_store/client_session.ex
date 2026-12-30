defmodule FerricStore.ClientSession do
  @moduledoc false

  alias FerricStore.{ClientIdentity, Types}
  alias FerricStore.HTTP.Options, as: HTTPOptions

  @unix_epoch_gregorian_seconds 62_167_219_200
  @http_date_margin_ms 1_000

  @precision_http_date 1
  @precision_exact 2

  @months %{
    "Jan" => 1,
    "Feb" => 2,
    "Mar" => 3,
    "Apr" => 4,
    "May" => 5,
    "Jun" => 6,
    "Jul" => 7,
    "Aug" => 8,
    "Sep" => 9,
    "Oct" => 10,
    "Nov" => 11,
    "Dec" => 12
  }

  @type clock :: :atomics.atomics_ref()
  @type reading :: :none | {:http_date, integer()} | {:exact, integer()}

  @spec new_clock() :: clock()
  def new_clock, do: :atomics.new(2, signed: true)

  @spec username(term()) :: binary() | nil
  def username(client) when is_pid(client) do
    case ClientIdentity.endpoint(client) do
      {:ok, endpoint} -> lookup_username(endpoint)
      _unavailable -> nil
    end
  end

  def username(_other), do: nil

  @spec server_clock(term()) :: reading()
  def server_clock(client) when is_pid(client) do
    with {:ok, endpoint} <- ClientIdentity.endpoint(client),
         [{:server_clock, clock}] <- safe_lookup(endpoint, :server_clock) do
      read_clock(clock)
    else
      _none -> :none
    end
  end

  def server_clock(_other), do: :none

  @spec read_clock(clock() | nil) :: reading()
  def read_clock(nil), do: :none

  def read_clock(clock) do
    case :atomics.get(clock, 2) do
      @precision_exact -> {:exact, :atomics.get(clock, 1)}
      @precision_http_date -> {:http_date, :atomics.get(clock, 1)}
      _none -> :none
    end
  end

  @spec record_exact(clock() | nil, integer(), integer()) :: :ok
  def record_exact(clock, server_now_ms, mono_ms \\ System.monotonic_time(:millisecond))

  def record_exact(nil, _server_now_ms, _mono_ms), do: :ok

  def record_exact(clock, server_now_ms, mono_ms)
      when is_integer(server_now_ms) and is_integer(mono_ms) do
    :atomics.put(clock, 1, server_now_ms - mono_ms)
    :atomics.put(clock, 2, @precision_exact)
    :ok
  end

  @spec record_http_date(clock() | nil, integer(), integer()) :: :ok
  def record_http_date(clock, date_ms, mono_ms \\ System.monotonic_time(:millisecond))

  def record_http_date(nil, _date_ms, _mono_ms), do: :ok

  def record_http_date(clock, date_ms, mono_ms)
      when is_integer(date_ms) and is_integer(mono_ms) do
    if :atomics.get(clock, 2) < @precision_exact do
      # HTTP Date truncates sub-seconds (date_ms <= server_now < date_ms + 1_000).
      # Shift server_now forward by +1_000 ms so remaining_ms = expires_at_ms - server_now
      # carries a conservative -1_000 ms margin and never overestimates TTL.
      :atomics.put(clock, 1, date_ms + @http_date_margin_ms - mono_ms)
      :atomics.put(clock, 2, @precision_http_date)
    end

    :ok
  end

  @spec observe_http_headers(clock() | nil, [{binary(), binary()}]) :: :ok
  def observe_http_headers(nil, _headers), do: :ok

  def observe_http_headers(clock, headers) when is_list(headers) do
    with {_name, value} <-
           Enum.find(headers, fn {name, _val} ->
             is_binary(name) and String.downcase(name) == "date"
           end),
         {:ok, date_ms} <- parse_http_date_ms(value) do
      record_http_date(clock, date_ms)
    else
      _missing_or_invalid -> :ok
    end
  end

  def observe_http_headers(_clock, _headers), do: :ok

  @spec observe_hello(clock() | nil, term()) :: :ok
  def observe_hello(nil, _hello), do: :ok

  def observe_hello(clock, hello) when is_map(hello) do
    server_now =
      Types.get(hello, "server_now_ms") ||
        Types.get(hello, "server_time_ms") ||
        nested_server_now(Types.get(hello, "capabilities"))

    if is_integer(server_now) and server_now > 0,
      do: record_exact(clock, server_now),
      else: :ok
  end

  def observe_hello(_clock, _hello), do: :ok

  @spec parse_http_date_ms(binary()) :: {:ok, integer()} | :error
  def parse_http_date_ms(value) when is_binary(value) do
    case String.split(String.trim(value), ~r/\s+/) do
      [_dow, day_s, mon_s, year_s, time_s, "GMT"] ->
        parse_imf_fixdate(day_s, mon_s, year_s, time_s)

      _other ->
        :error
    end
  end

  def parse_http_date_ms(_other), do: :error

  defp parse_imf_fixdate(day_s, mon_s, year_s, time_s) do
    with {:ok, month} <- Map.fetch(@months, mon_s),
         {day, ""} <- Integer.parse(day_s),
         {year, ""} <- Integer.parse(year_s),
         [h_s, m_s, s_s] <- String.split(time_s, ":"),
         {hour, ""} <- Integer.parse(h_s),
         {minute, ""} <- Integer.parse(m_s),
         {second, ""} <- Integer.parse(s_s),
         true <-
           :calendar.valid_date(year, month, day) and
             hour in 0..23 and minute in 0..59 and second in 0..60 do
      clamped_second = min(second, 59)

      gregorian =
        :calendar.datetime_to_gregorian_seconds(
          {{year, month, day}, {hour, minute, clamped_second}}
        )

      {:ok, (gregorian - @unix_epoch_gregorian_seconds) * 1_000}
    else
      _invalid -> :error
    end
  end

  defp lookup_username(endpoint) do
    case safe_lookup(endpoint, :username) do
      [{:username, user}] when is_binary(user) ->
        user

      _missing ->
        case safe_lookup(endpoint, :config) do
          [{:config, %HTTPOptions{username: user}}] when is_binary(user) -> user
          _other -> nil
        end
    end
  end

  defp nested_server_now(caps) when is_map(caps),
    do: Types.get(caps, "server_now_ms") || Types.get(caps, "server_time_ms")

  defp nested_server_now(_other), do: nil

  defp safe_lookup(endpoint, key) do
    :ets.lookup(endpoint, key)
  rescue
    ArgumentError -> []
  end
end
