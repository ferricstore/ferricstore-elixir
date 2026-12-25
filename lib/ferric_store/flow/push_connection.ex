defmodule FerricStore.Flow.PushConnection do
  @moduledoc false

  alias FerricStore.{DeadlineBudget, Protocol, URL}
  alias FerricStore.Protocol.{FlowClaimPartitionsCodec, FlowPushCodec}
  alias FerricStore.SDK.Native.{Connection, ConnectionOptions, SessionBootstrap}

  @default_timeout 5_000
  @default_client_name "ferricstore-elixir-push"

  @spec open(binary() | keyword() | map(), pid(), keyword()) ::
          {:ok, pid(), map()} | {:error, term()}
  def open(target, owner, opts) when is_pid(owner) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)
    deadline = DeadlineBudget.new(timeout)

    with {:ok, endpoint, bootstrap_opts} <- resolve_target(target, owner, opts),
         {:ok, conn} <- Connection.start(endpoint),
         :ok <- bootstrap(conn, bootstrap_opts, deadline) do
      {:ok, conn, endpoint}
    else
      {:error, _reason} = error -> error
    end
  end

  @spec subscribe(pid(), pos_integer(), non_neg_integer(), pos_integer(), map(), timeout()) ::
          :ok | {:error, term()}
  def subscribe(conn, subscription_id, initial_credits, max_batch, claim_payload, timeout) do
    with {:ok, body} <-
           encode_subscribe(subscription_id, initial_credits, max_batch, claim_payload),
         {:ok, _reply} <-
           Connection.request(
             conn,
             FlowPushCodec.subscribe_opcode(),
             FlowClaimPartitionsCodec.custom_payload(body, claim_payload),
             1,
             timeout
           ) do
      :ok
    end
  end

  @spec grant_credits(pid(), pos_integer(), non_neg_integer(), boolean(), timeout()) ::
          :ok | {:error, term()}
  def grant_credits(conn, subscription_id, credits, true, _timeout) do
    with {:ok, body} <- encode_credit(subscription_id, credits) do
      Connection.send_no_reply(
        conn,
        FlowPushCodec.credit_opcode(),
        Protocol.custom_payload(body),
        1
      )
    end
  end

  def grant_credits(conn, subscription_id, credits, false, timeout) do
    with {:ok, body} <- encode_credit(subscription_id, credits),
         {:ok, _reply} <-
           Connection.request(
             conn,
             FlowPushCodec.credit_opcode(),
             Protocol.custom_payload(body),
             1,
             timeout
           ) do
      :ok
    end
  end

  @spec unsubscribe(pid(), pos_integer(), timeout()) :: :ok
  def unsubscribe(conn, subscription_id, timeout) do
    case FlowPushCodec.unsubscribe_payload(subscription_id) do
      {:ok, body} ->
        _ =
          Connection.request(
            conn,
            FlowPushCodec.unsubscribe_opcode(),
            Protocol.custom_payload(body),
            1,
            timeout
          )

        :ok

      :error ->
        :ok
    end
  catch
    :exit, _reason -> :ok
  end

  @spec teardown(map(), timeout()) :: :ok
  def teardown(%{conn: conn, conn_ref: ref, subscription_id: sub_id, closed: closed?}, timeout) do
    if is_pid(conn) and Process.alive?(conn) do
      if is_reference(ref), do: Process.demonitor(ref, [:flush])
      unless closed?, do: unsubscribe(conn, sub_id, timeout)
      Connection.close(conn)
    end

    :ok
  end

  defp bootstrap(conn, bootstrap_opts, deadline) do
    opts =
      Keyword.put(bootstrap_opts, :request_timeout, fn ->
        DeadlineBudget.request_timeout(deadline)
      end)

    case SessionBootstrap.establish(conn, opts) do
      {:ok, _topology, _events} ->
        :ok

      {:error, _reason} = error ->
        Connection.close(conn)
        error
    end
  catch
    :exit, reason ->
      Connection.close(conn)
      {:error, reason}
  end

  defp resolve_target(url, owner, opts) when is_binary(url) do
    with {:ok, parsed} <- URL.parse(url) do
      merged =
        opts
        |> Keyword.put_new(:tls, parsed.tls)
        |> put_if_present(:username, parsed.username)
        |> put_if_present(:password, parsed.password)

      build_endpoint(parsed.host, parsed.port, owner, merged)
    end
  end

  defp resolve_target(target, owner, opts) when is_list(target) do
    merged = Keyword.merge(target, opts)

    case {Keyword.get(merged, :host), Keyword.get(merged, :port), Keyword.get(merged, :seeds)} do
      {host, port, _seeds} when is_binary(host) and is_integer(port) and port in 1..65_535 ->
        build_endpoint(host, port, owner, merged)

      {_host, _port, [{host, port} | _rest]}
      when is_binary(host) and is_integer(port) and port in 1..65_535 ->
        build_endpoint(host, port, owner, merged)

      _invalid ->
        {:error, {:invalid_push_target, target}}
    end
  end

  defp resolve_target(%{host: host, port: port} = target, owner, opts)
       when is_binary(host) and is_integer(port) and port in 1..65_535 do
    merged = target |> Map.to_list() |> Keyword.merge(opts)
    build_endpoint(host, port, owner, merged)
  end

  defp resolve_target(target, _owner, _opts), do: {:error, {:invalid_push_target, target}}

  defp build_endpoint(host, port, owner, opts) do
    conn_opts = opts |> Keyword.take(ConnectionOptions.keys()) |> Map.new()

    endpoint =
      conn_opts
      |> Map.put(:host, host)
      |> Map.put(:port, port)
      |> Map.put(:tls, Keyword.get(opts, :tls, false))
      |> Map.put(:event_handler, owner)
      |> Map.put(:owner, owner)

    bootstrap_opts = [
      client_name: Keyword.get(opts, :client_name, @default_client_name),
      username: Keyword.get(opts, :username),
      password: Keyword.get(opts, :password)
    ]

    {:ok, endpoint, bootstrap_opts}
  end

  defp encode_subscribe(subscription_id, initial_credits, max_batch, claim_payload) do
    case FlowPushCodec.subscribe_payload(
           subscription_id,
           initial_credits,
           max_batch,
           claim_payload
         ) do
      {:ok, body} -> {:ok, body}
      :error -> {:error, :invalid_push_subscribe_payload}
    end
  end

  defp encode_credit(subscription_id, credits) do
    case FlowPushCodec.credit_payload(subscription_id, credits) do
      {:ok, body} -> {:ok, body}
      :error -> {:error, {:invalid_push_credits, credits}}
    end
  end

  defp put_if_present(opts, _key, nil), do: opts
  defp put_if_present(opts, key, value), do: Keyword.put_new(opts, key, value)
end
